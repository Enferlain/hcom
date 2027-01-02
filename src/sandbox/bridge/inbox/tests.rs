use super::*;
use crate::sandbox::directory::{Access, HostIdentity, Placement};
use crate::sandbox::protocol::{
    Frame, FrameBody, Intent, MAX_ENCODED_FRAME, MessagePayload, Origin, Receiver, VERSION,
    write_frame,
};
use crate::sandbox::store::Import;
use crate::tool::Tool;

fn message(origin: Origin, sequence: i64, target: &str) -> Message {
    Message::new(
        MessageId { origin, sequence },
        MessagePayload {
            assigned_result: false,
            expects_result: false,
            validation: Vec::new(),
            artifact: None,
            result: None,
            conversation: None,
            target: target.into(),
            target_generation: None,
            sender_routing_generation: None,
            broadcast: false,
            thread: Some("thread".into()),
            reply_to: None,
            intent: Intent::Request,
            text: "hello".into(),
        },
    )
    .unwrap()
}

fn addressed(mut message: Message, generation: &str) -> Message {
    message.payload.target_generation = Some(generation.into());
    Message::new(message.id, message.payload).unwrap()
}

fn event(db: &HcomDb, id: i64) -> Value {
    let json: String = db
        .conn()
        .query_row(
            "SELECT data FROM events WHERE id = ? AND type = 'message'",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&json).unwrap()
}

#[test]
fn local_guest_inbox_maps_recipient_and_publishes_only_after_commit() {
    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("guest.db")).unwrap();
    db.conn()
        .execute_batch(
            "INSERT INTO instances (name, created_at, last_event_id)
         VALUES ('guest', 1, 3), ('unrelated', 2, 7);",
        )
        .unwrap();
    let store = Store::initialize(&db).unwrap();
    let binding = Binding {
        team: "team".into(),
        sandbox: "sandbox".into(),
        worker: Origin {
            worker: "guest.realm".into(),
            generation: "one".into(),
            incarnation: store.incarnation().into(),
        },
    };
    let sender = Origin {
        worker: "host".into(),
        generation: "one".into(),
        incarnation: uuid::Uuid::new_v4().to_string(),
    };
    let input = addressed(
        message(sender, 1, &binding.worker.worker),
        &binding.worker.generation,
    );
    let local_worker = LocalWorker {
        name: "guest".into(),
        created_at: 1.0,
    };
    let mut inbox = GuestInbox::new(&db, &binding, &local_worker).unwrap();
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    db.upsert_notify_endpoint("guest", "pty", listener.local_addr().unwrap().port())
        .unwrap();

    db.conn()
        .execute_batch(
            "CREATE TEMP TRIGGER reject_once BEFORE INSERT ON sandbox_inbox
         BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        )
        .unwrap();
    let mut rollback_peer = super::super::peer::Peer::new(
        &store,
        &binding,
        1,
        Receiver::Guest,
        None,
        Default::default(),
        None,
    )
    .unwrap();
    let failure = feed(&mut rollback_peer, &binding, 1, &input, &mut inbox);
    assert!(failure.is_err());
    assert_eq!(db.get_last_event_id(), 0);
    assert!(db.get_thread_members("thread").is_empty());
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    db.conn().execute_batch("DROP TRIGGER reject_once").unwrap();

    let mut peer = super::super::peer::Peer::new(
        &store,
        &binding,
        2,
        Receiver::Guest,
        None,
        Default::default(),
        None,
    )
    .unwrap();
    feed(&mut peer, &binding, 2, &input, &mut inbox).unwrap();
    listener
        .accept()
        .expect("committed event wakes the local guest");
    let first = db.get_last_event_id();
    assert_eq!(event(&db, first)["delivered_to"], json!(["guest"]));
    assert_eq!(event(&db, first)["_sandbox"]["id"], json!(input.id));
    assert!(db.get_thread_members("thread").contains(&"guest".into()));

    let mut reply = message(input.id.origin.clone(), 2, &binding.worker.worker);
    reply.payload.reply_to = Some(input.id.clone());
    reply.payload.intent = Intent::Ack;
    let reply = Message::new(reply.id, reply.payload).unwrap();
    let Imported::New(id) = apply(&store, Receiver::Guest, &binding, &reply, &mut inbox) else {
        panic!("expected new reply")
    };
    assert_eq!(event(&db, id)["reply_to_local"], first);
    assert!(matches!(
        apply(&store, Receiver::Guest, &binding, &reply, &mut inbox),
        Imported::Replay
    ));
    let mut next = message(input.id.origin.clone(), 3, &binding.worker.worker);
    next.payload.reply_to = Some(reply.id.clone());
    next.payload.intent = Intent::Ack;
    let next = Message::new(next.id, next.payload).unwrap();
    assert!(
        store
            .import(Receiver::Guest, &binding, &next, now_epoch_i64(), |tx| {
                inbox.insert(tx, &next)
            })
            .is_err()
    );
    assert_eq!(
        db.get_instance_full("unrelated")
            .unwrap()
            .unwrap()
            .last_event_id,
        7
    );
    db.conn()
        .execute(
            "UPDATE instances SET created_at = 3 WHERE name = 'guest'",
            [],
        )
        .unwrap();
    let stale = message(reply.id.origin, 3, &binding.worker.worker);
    assert!(
        store
            .import(Receiver::Guest, &binding, &stale, now_epoch_i64(), |tx| {
                inbox.insert(tx, &stale)
            })
            .is_err()
    );
}

fn feed(
    peer: &mut super::super::peer::Peer<'_, '_>,
    binding: &Binding,
    epoch: i64,
    message: &Message,
    inbox: &mut GuestInbox<'_>,
) -> Result<()> {
    let mut bytes = vec![];
    for body in [
        FrameBody::Hello {
            max_frame_bytes: MAX_ENCODED_FRAME,
            directory: None,
        },
        FrameBody::Deliver(message.clone()),
    ] {
        write_frame(
            &mut bytes,
            &Frame {
                version: VERSION,
                epoch,
                binding: binding.clone(),
                body,
            },
        )?;
    }
    let mut reader = bytes.as_slice();
    while !reader.is_empty() {
        peer.read_step(&mut reader, inbox)?;
    }
    Ok(())
}

enum Imported {
    New(i64),
    Replay,
}

fn apply(
    store: &Store<'_>,
    receiver: Receiver,
    binding: &Binding,
    message: &Message,
    inbox: &mut impl Inbound,
) -> Imported {
    match store
        .import(receiver, binding, message, now_epoch_i64(), |tx| {
            inbox.insert(tx, message)
        })
        .unwrap()
    {
        Import::Inserted(event) => {
            inbox.committed(event);
            Imported::New(event)
        }
        Import::Replay(_) => Imported::Replay,
        Import::Rejected => panic!("fixture message was unexpectedly rejected"),
    }
}

#[test]
fn host_inbox_delivers_to_enrolled_local_or_forwards_to_same_team() {
    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    db.conn()
        .execute_batch(
            "INSERT INTO instances (name, created_at) VALUES ('host', 1), ('outsider', 2), ('member', 3);",
        )
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "host").unwrap();
    let member = HostIdentity::capture(&db, &identity).unwrap();
    let store = Store::initialize(&db).unwrap();
    let team = store.create_team(Some(&member)).unwrap();
    let enroll_local = || {
        let local = crate::identity::resolve_from_name(&db, "member").unwrap();
        let local = HostIdentity::capture(&db, &local).unwrap();
        store
            .enroll_host(&team.id, Access::Host(&member), &local)
            .unwrap();
    };
    enroll_local();
    let make_worker = |name| {
        store
            .reserve_worker(
                &team.id,
                Access::Host(&member),
                name,
                Tool::Claude,
                Placement {
                    gateway: "gateway",
                    workspace: "default",
                    sandbox: name,
                    incarnation: &uuid::Uuid::new_v4().to_string(),
                },
            )
            .unwrap()
    };
    let source = make_worker("source").binding;
    let destination = make_worker("destination").binding;
    let other_team = store.create_team(None).unwrap();
    let outside = store
        .reserve_worker(
            &other_team.id,
            Access::Controller(other_team.external_controller.as_ref().unwrap()),
            "outside",
            Tool::Codex,
            Placement {
                gateway: "other-gateway",
                workspace: "outside-workspace",
                sandbox: "outside-sandbox",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap();
    let snapshot = store.snapshot_directory(&source).unwrap().unwrap();
    assert_eq!(
        snapshot,
        vec![
            TeamPeer {
                name: destination.worker.worker.clone(),
                alias: Some("destination".into()),
                generation: destination.worker.generation.clone(),
            },
            TeamPeer {
                name: "host".into(),
                alias: None,
                generation: host_recipient_generation(db.conn(), "host", 1.0).unwrap(),
            },
            TeamPeer {
                name: "member".into(),
                alias: None,
                generation: host_recipient_generation(db.conn(), "member", 3.0).unwrap(),
            },
        ]
    );
    assert_ne!(
        store.snapshot_directory(&outside.binding).unwrap().unwrap(),
        snapshot
    );
    let mut inbox = HostInbox::new(&db, &store, &source);

    let local = addressed(
        message(source.worker.clone(), 1, "member"),
        &host_recipient_generation(db.conn(), "member", 3.0).unwrap(),
    );
    let Imported::New(id) = apply(&store, Receiver::Host, &source, &local, &mut inbox) else {
        panic!("expected local import")
    };
    assert_eq!(event(&db, id)["mentions"], json!(["member"]));

    let forwarded = addressed(
        message(source.worker.clone(), 2, &destination.worker.worker),
        &destination.worker.generation,
    );
    let Imported::New(id) = apply(&store, Receiver::Host, &source, &forwarded, &mut inbox) else {
        panic!("expected forwarded import")
    };
    assert_eq!(
        event(&db, id)["queued_to"],
        json!([destination.worker.worker])
    );
    assert_eq!(event(&db, id)["delivered_to"], json!([]));
    assert_eq!(
        store.next_pending(&destination, now_epoch_i64()).unwrap(),
        Some(forwarded.clone())
    );

    let import = |inbox: &mut HostInbox<'_, '_>, message: &Message| {
        store.import(Receiver::Host, &source, message, now_epoch_i64(), |tx| {
            inbox.insert(tx, message)
        })
    };
    let before = db.get_last_event_id();
    let unauthorized = addressed(
        message(source.worker.clone(), 3, "outsider"),
        &host_recipient_generation(db.conn(), "outsider", 2.0).unwrap(),
    );
    assert_eq!(import(&mut inbox, &unauthorized).unwrap(), Import::Rejected);
    let unbound = message(source.worker.clone(), 4, "member");
    assert!(
        import(&mut inbox, &unbound)
            .unwrap_err()
            .to_string()
            .contains("requires a target generation")
    );

    db.conn()
        .execute(
            "UPDATE instances SET created_at = 4 WHERE name = 'member'",
            [],
        )
        .unwrap();
    enroll_local();
    let stale_local = addressed(
        message(source.worker.clone(), 4, "member"),
        &host_recipient_generation(db.conn(), "member", 3.0).unwrap(),
    );
    assert_eq!(import(&mut inbox, &stale_local).unwrap(), Import::Rejected);

    store
        .retire_worker(Access::Host(&member), &destination)
        .unwrap();
    let replacement = make_worker("destination").binding;
    assert_eq!(replacement.worker.worker, destination.worker.worker);
    assert_ne!(replacement.worker.generation, destination.worker.generation);
    let stale_guest = addressed(
        message(source.worker.clone(), 5, &destination.worker.worker),
        &destination.worker.generation,
    );
    assert_eq!(import(&mut inbox, &stale_guest).unwrap(), Import::Rejected);
    assert_eq!(db.get_last_event_id(), before);
    assert!(
        store
            .next_pending(&replacement, now_epoch_i64())
            .unwrap()
            .is_none()
    );
}

#[test]
fn guest_handshake_replaces_its_persisted_directory_on_reconnect() {
    use super::super::peer::Peer;

    let root = tempfile::tempdir().unwrap();
    let guest_db = HcomDb::open_at(&root.path().join("guest.db")).unwrap();
    guest_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('guest', 1)",
            [],
        )
        .unwrap();
    let guest_store = Store::initialize(&guest_db).unwrap();
    let binding = Binding {
        team: "team".into(),
        sandbox: "sandbox".into(),
        worker: Origin {
            worker: "guest.realm".into(),
            generation: "one".into(),
            incarnation: guest_store.incarnation().into(),
        },
    };
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    let host_store = Store::initialize(&host_db).unwrap();
    let local = LocalWorker {
        name: "guest".into(),
        created_at: 1.0,
    };
    let mut inbox = GuestInbox::new(&guest_db, &binding, &local).unwrap();
    let peer = TeamPeer {
        name: "host".into(),
        alias: None,
        generation: host_recipient_generation(host_db.conn(), "host", 2.0).unwrap(),
    };
    let retired = TeamPeer {
        name: "other.realm".into(),
        alias: Some("other".into()),
        generation: "two".into(),
    };

    let stored = || {
        let raw: String = guest_db
            .conn()
            .query_row(
                "SELECT peers FROM sandbox_guest_directory WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_str::<Vec<TeamPeer>>(&raw).unwrap()
    };
    let handshake =
        |inbox: &mut GuestInbox<'_>, epoch, peers: Option<Vec<TeamPeer>>| -> Result<()> {
            let mut host = Peer::new(
                &host_store,
                &binding,
                epoch,
                Receiver::Host,
                None,
                Default::default(),
                peers,
            )?;
            let mut guest = Peer::new(
                &guest_store,
                &binding,
                epoch,
                Receiver::Guest,
                None,
                Default::default(),
                None,
            )?;
            let mut hello = Vec::new();
            while host.write_step(&mut hello)? {}
            let mut input = hello.as_slice();
            while !input.is_empty() {
                guest.read_step(&mut input, inbox)?;
            }
            ensure!(
                guest.is_ready(),
                "guest did not finish its directory handshake"
            );
            let mut ack = Vec::new();
            while guest.write_step(&mut ack)? {}
            let mut input = ack.as_slice();
            while !input.is_empty() {
                host.read_step(&mut input, &mut super::super::stage_guest_message)?;
            }
            assert!(host.is_ready());
            Ok(())
        };
    handshake(&mut inbox, 1, Some(vec![peer.clone(), retired.clone()])).unwrap();
    assert_eq!(stored(), vec![peer.clone(), retired]);
    handshake(&mut inbox, 2, Some(vec![peer.clone()])).unwrap();
    assert_eq!(stored(), vec![peer.clone()]);
    handshake(&mut inbox, 3, None).unwrap();
    assert!(stored().is_empty());
    handshake(&mut inbox, 4, Some(vec![peer.clone()])).unwrap();

    guest_db
        .conn()
        .execute(
            "UPDATE instances SET created_at = 2 WHERE name = 'guest'",
            [],
        )
        .unwrap();
    let local_replacement = LocalWorker {
        name: "guest".into(),
        created_at: 2.0,
    };
    let mut replacement = GuestInbox::new(&guest_db, &binding, &local_replacement).unwrap();
    assert!(handshake(&mut replacement, 5, None).is_err());
    assert_eq!(stored(), vec![peer]);
}

#[test]
fn live_directory_update_propagates_late_join_and_retirement_for_direct_send() {
    use super::super::peer::Peer;
    use clap::Parser;

    let root = tempfile::tempdir().unwrap();
    let omp_db = HcomDb::open_at(&root.path().join("omp.db")).unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    omp_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('omp', 1)",
            [],
        )
        .unwrap();
    host_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 2)",
            [],
        )
        .unwrap();
    let omp_store = Store::initialize(&omp_db).unwrap();
    let host_store = Store::initialize(&host_db).unwrap();
    let owner_row = crate::identity::resolve_from_name(&host_db, "owner").unwrap();
    let owner = HostIdentity::capture(&host_db, &owner_row).unwrap();
    let team = host_store.create_team(Some(&owner)).unwrap();
    host_store
        .enroll_host(&team.id, Access::Host(&owner), &owner)
        .unwrap();

    // First VM (omp) launches and completes Hello before claude joins.
    let omp = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&owner),
            "omp",
            Tool::Omp,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "omp-vm",
                incarnation: omp_store.incarnation(),
            },
        )
        .unwrap();
    let local = LocalWorker {
        name: "omp".into(),
        created_at: 1.0,
    };
    let mut omp_inbox = GuestInbox::new(&omp_db, &omp.binding, &local).unwrap();
    let initial_dir = host_store.snapshot_directory(&omp.binding).unwrap();
    let mut host_peer = Peer::new(
        &host_store,
        &omp.binding,
        1,
        Receiver::Host,
        None,
        Default::default(),
        initial_dir,
    )
    .unwrap();
    let mut guest_peer = Peer::new(
        &omp_store,
        &omp.binding,
        1,
        Receiver::Guest,
        None,
        Default::default(),
        None,
    )
    .unwrap();
    let pump_h2g =
        |host: &mut Peer<'_, '_>, guest: &mut Peer<'_, '_>, inbox: &mut GuestInbox<'_>| {
            let mut wire = Vec::new();
            while host.write_step(&mut wire).unwrap() {}
            let mut input = wire.as_slice();
            while !input.is_empty() {
                guest.read_step(&mut input, inbox).unwrap();
            }
        };
    let pump_g2h = |guest: &mut Peer<'_, '_>, host: &mut Peer<'_, '_>| {
        let mut wire = Vec::new();
        while guest.write_step(&mut wire).unwrap() {}
        let mut input = wire.as_slice();
        while !input.is_empty() {
            host.read_step(&mut input, &mut super::super::stage_guest_message)
                .unwrap();
        }
    };
    pump_h2g(&mut host_peer, &mut guest_peer, &mut omp_inbox);
    pump_g2h(&mut guest_peer, &mut host_peer);
    assert!(host_peer.is_ready() && guest_peer.is_ready());

    // No-op when membership has not changed.
    assert!(!host_peer.poll_directory_now().unwrap());

    // Second VM (claude) joins the SAME team AFTER omp's Hello completed.
    let claude = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&owner),
            "claude",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "claude-vm",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap();
    let omp_id = crate::identity::resolve_from_name(&omp_db, "omp").unwrap();
    let sender_ctx = crate::shared::CommandContext {
        explicit_name: None,
        identity: Some(omp_id),
        go: true,
        identity_warning: None,
    };
    let try_resolve = |target: &str| {
        crate::sandbox::guest_send::resolve(
            &omp_db,
            sender_ctx.identity.as_ref().unwrap(),
            Some(&[target.to_string()]),
            false,
            None,
            false,
        )
    };
    // Before live directory push: reproduces the real-use failure.
    let err = match try_resolve(&claude.binding.worker.worker) {
        Err(err) => err,
        Ok(_) => panic!("expected missing peer before live directory update"),
    };
    assert!(
        err.to_string().contains("No sandbox team peer"),
        "unexpected error: {err:#}"
    );

    // Host polls directory and pushes UpdateDirectory live over the existing bridge.
    assert!(host_peer.poll_directory_now().unwrap());
    pump_h2g(&mut host_peer, &mut guest_peer, &mut omp_inbox);
    assert!(!host_peer.poll_directory_now().unwrap());

    // Now omp resolves and sends directly to claude by canonical name AND alias!
    assert!(
        try_resolve(&claude.binding.worker.worker)
            .unwrap()
            .is_some()
    );
    assert!(try_resolve("claude").unwrap().is_some());
    let mut args = crate::commands::send::SendArgs::try_parse_from([
        "send",
        &format!("@{}", claude.binding.worker.worker),
        "--intent",
        "inform",
        "--",
        "hello from omp",
    ])
    .unwrap();
    args.had_separator = true;
    assert_eq!(
        crate::commands::send::cmd_send(&omp_db, &args, Some(&sender_ctx)),
        0
    );

    // Retiring claude pushes another live UpdateDirectory removing it.
    host_db
        .conn()
        .execute(
            "UPDATE sandbox_workers SET retired = 1 WHERE name = ?1",
            [&claude.binding.worker.worker],
        )
        .unwrap();
    assert!(host_peer.poll_directory_now().unwrap());
    pump_h2g(&mut host_peer, &mut guest_peer, &mut omp_inbox);
    assert!(try_resolve(&claude.binding.worker.worker).is_err());
}

#[test]
fn a_lost_rejection_receipt_replays_and_releases_the_next_guest_message() {
    use super::super::peer::Peer;
    use crate::sandbox::store::Delivery;

    fn transfer(
        from: &mut Peer<'_, '_>,
        to: &mut Peer<'_, '_>,
        inbox: &mut impl Inbound,
    ) -> Result<()> {
        let mut bytes = Vec::new();
        while from.write_step(&mut bytes)? {}
        let mut input = bytes.as_slice();
        while !input.is_empty() {
            to.read_step(&mut input, inbox)?;
        }
        Ok(())
    }
    fn exchange(from: &mut Peer<'_, '_>, to: &mut Peer<'_, '_>, inbox: &mut impl Inbound) {
        transfer(from, to, inbox).unwrap();
    }

    let root = tempfile::tempdir().unwrap();
    let guest_db = HcomDb::open_at(&root.path().join("guest.db")).unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    let guest_store = Store::initialize(&guest_db).unwrap();
    let mut limits = crate::sandbox::admission::Limits::default();
    // One rejected head and eight additional denials fill this window.
    limits.pace.messages = 9;
    limits.pace_seconds = 3600;
    let host_store = Store::with_limits(&host_db, limits).unwrap();
    host_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('host', 1), ('owner', 2)",
            [],
        )
        .unwrap();
    let owner = crate::identity::resolve_from_name(&host_db, "owner").unwrap();
    let owner = HostIdentity::capture(&host_db, &owner).unwrap();
    let team = host_store.create_team(Some(&owner)).unwrap();
    let worker = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&owner),
            "worker",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "sandbox",
                incarnation: guest_store.incarnation(),
            },
        )
        .unwrap();
    let binding = &worker.binding;
    let now = now_epoch_i64();
    let queue = |target: &str, generation: &str, text: &str| {
        let mut payload = addressed(message(binding.worker.clone(), 1, target), generation).payload;
        // Use the queue directly to exercise the host boundary independently of guest CLI checks.
        payload.text = text.into();
        guest_store
            .enqueue(
                Receiver::Host,
                binding,
                binding.worker.clone(),
                payload,
                now,
                super::super::stage_guest_message,
            )
            .unwrap()
    };
    let owner_generation = host_recipient_generation(host_db.conn(), "owner", 2.0).unwrap();
    let expired = queue("owner", &owner_generation, "expired");
    guest_db
        .conn()
        .execute(
            "UPDATE sandbox_outbox SET expires_at = ?1 WHERE sequence = ?2",
            params![now - 1, expired.id.sequence],
        )
        .unwrap();
    let rejected = queue("owner", &owner_generation, "blocked\u{1b}text");
    let outsider_generation = host_recipient_generation(host_db.conn(), "host", 1.0).unwrap();
    let mut denied = vec![
        queue("host", &outsider_generation, "outside the team"),
        queue("mention", "unassigned", "reserved target"),
        queue(crate::shared::SENDER, "unassigned", "system target"),
    ];
    denied.extend(
        [
            "bel\u{0007}seq",
            "cr\rseq",
            "del\u{007f}seq",
            "c1\u{009b}seq",
            " \n\t ",
        ]
        .map(|text| queue("owner", &owner_generation, text)),
    );
    let literal = "printf '\\n'\n\tselect 1";
    let valid = queue("owner", &owner_generation, literal);
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    host_db
        .upsert_notify_endpoint("owner", "pty", listener.local_addr().unwrap().port())
        .unwrap();
    let mut host_inbox = HostInbox::new(&host_db, &host_store, binding);
    let mut guest_inbox = super::super::stage_guest_message;
    let connect = |epoch| {
        (
            Peer::new(
                &host_store,
                binding,
                epoch,
                Receiver::Host,
                None,
                Default::default(),
                None,
            )
            .unwrap(),
            Peer::new(
                &guest_store,
                binding,
                epoch,
                Receiver::Guest,
                None,
                Default::default(),
                None,
            )
            .unwrap(),
        )
    };

    {
        let (mut host, mut guest) = connect(1);
        exchange(&mut host, &mut guest, &mut guest_inbox);
        exchange(&mut guest, &mut host, &mut host_inbox);
        assert!(guest.poll_outbox().unwrap());
        exchange(&mut guest, &mut host, &mut host_inbox);
        assert!(host.receipt_pending());
        assert_eq!(host_db.get_last_event_id(), 0);
        // Drop both peers after the durable rejection and before its receipt.
    }
    assert_eq!(
        guest_store.delivery(&rejected.id, now).unwrap(),
        Some(Delivery::Pending)
    );
    assert_eq!(
        guest_store.delivery(&expired.id, now - 2).unwrap(),
        Some(Delivery::Expired)
    );
    assert_eq!(
        guest_store.next_pending(binding, now - 2).unwrap(),
        Some(rejected.clone())
    );
    assert!(
        guest_store
            .reject(binding, &rejected.id, &[0; 32], now)
            .is_err()
    );
    let (mut host, mut guest) = connect(2);
    exchange(&mut host, &mut guest, &mut guest_inbox);
    exchange(&mut guest, &mut host, &mut host_inbox);
    assert!(guest.poll_outbox().unwrap());
    exchange(&mut guest, &mut host, &mut host_inbox);
    exchange(&mut host, &mut guest, &mut guest_inbox);
    assert_eq!(
        guest_store.delivery(&rejected.id, now).unwrap(),
        Some(Delivery::Rejected)
    );
    assert!(
        guest_store
            .acknowledge(binding, &rejected.id, &rejected.digest, now)
            .is_err()
    );
    for denied in denied {
        assert!(guest.poll_outbox().unwrap());
        exchange(&mut guest, &mut host, &mut host_inbox);
        exchange(&mut host, &mut guest, &mut guest_inbox);
        assert_eq!(
            guest_store.delivery(&denied.id, now).unwrap(),
            Some(Delivery::Rejected)
        );
    }
    assert_eq!(host_db.get_last_event_id(), 0);
    assert!(host_db.get_thread_members("thread").is_empty());
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let accounting = || {
        host_db
            .conn()
            .query_row(
                "SELECT (SELECT count(*) FROM sandbox_rejected_head), messages, bytes
                 FROM sandbox_pacing",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .unwrap()
    };
    let before = accounting();
    assert_eq!((before.0, before.1), (1, limits.pace.messages));
    assert!(guest.poll_outbox().unwrap());
    let failure = transfer(&mut guest, &mut host, &mut host_inbox).unwrap_err();
    assert_eq!(failure.to_string(), "sandbox guest pacing quota exhausted");
    assert!(failure.is::<crate::sandbox::admission::QuotaExceeded>());
    assert_eq!(accounting(), before);
    assert!(!host.receipt_pending());
    assert_eq!(host_db.get_last_event_id(), 0);
    assert_eq!(
        guest_store.delivery(&valid.id, now).unwrap(),
        Some(Delivery::Pending)
    );
    drop((host, guest));
    // Advance the stored window without sleeping. A new epoch retries the
    // same queued ID, whose sender never received a terminal receipt.
    host_db
        .conn()
        .execute(
            "UPDATE sandbox_pacing SET started_at = ?",
            [now - limits.pace_seconds],
        )
        .unwrap();
    let (mut host, mut guest) = connect(3);
    exchange(&mut host, &mut guest, &mut guest_inbox);
    exchange(&mut guest, &mut host, &mut host_inbox);
    assert!(guest.poll_outbox().unwrap());
    exchange(&mut guest, &mut host, &mut host_inbox);
    exchange(&mut host, &mut guest, &mut guest_inbox);
    assert_eq!(
        guest_store.delivery(&valid.id, now).unwrap(),
        Some(Delivery::Accepted)
    );
    let delivered = event(&host_db, host_db.get_last_event_id());
    assert_eq!(delivered["delivered_to"], json!(["owner"]));
    assert_eq!(delivered["from"], json!(binding.worker.worker));
    assert_eq!(delivered["sender_kind"], "instance");
    assert_eq!(delivered["text"], literal);
    listener
        .accept()
        .expect("the valid message wakes the owner");
    assert!(host_db.get_unread_messages("host").is_empty());
    let messages: i64 = host_db
        .conn()
        .query_row(
            "SELECT count(*) FROM events WHERE type='message'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(messages, 1);
}

#[test]
fn delivered_guest_history_counts_against_run_team_and_host_limits() {
    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    let mut limits = crate::sandbox::admission::Limits::default();
    limits.run.messages = 2;
    limits.team.messages = 3;
    limits.host.messages = 4;
    let store = Store::with_limits(&db, limits).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1)",
            [],
        )
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "owner").unwrap();
    let owner = HostIdentity::capture(&db, &identity).unwrap();
    let first_team = store.create_team(Some(&owner)).unwrap();
    let second_team = store.create_team(Some(&owner)).unwrap();
    let reserve = |team: &str, alias| {
        store
            .reserve_worker(
                team,
                Access::Host(&owner),
                alias,
                Tool::Claude,
                Placement {
                    gateway: "gateway",
                    workspace: "default",
                    sandbox: alias,
                    incarnation: &uuid::Uuid::new_v4().to_string(),
                },
            )
            .unwrap()
            .binding
    };
    let a = reserve(&first_team.id, "alpha");
    let b = reserve(&first_team.id, "bravo");
    let c = reserve(&second_team.id, "charlie");
    let d = reserve(&second_team.id, "delta");
    let generation = host_recipient_generation(db.conn(), "owner", 1.0).unwrap();
    let now = now_epoch_i64();
    let deliver = |binding: &Binding, sequence| {
        let mut inbox = HostInbox::new(&db, &store, binding);
        let input = addressed(
            message(binding.worker.clone(), sequence, "owner"),
            &generation,
        );
        let outcome = store.import(Receiver::Host, binding, &input, now, |tx| {
            inbox.insert(tx, &input)
        })?;
        if let Import::Inserted(id) = outcome {
            inbox.committed(id);
            assert_eq!(event(&db, id)["delivered_to"], json!(["owner"]));
        }
        Ok::<_, anyhow::Error>(outcome)
    };
    for (binding, sequence, quota) in [
        (&a, 1, None),
        (&a, 2, None),
        (&a, 3, Some("run")),
        (&b, 1, None),
        (&b, 2, Some("team")),
        (&c, 1, None),
        (&d, 1, Some("host")),
    ] {
        if let Some(quota) = quota {
            for _ in 0..64 {
                assert_eq!(
                    deliver(binding, sequence).unwrap_err().to_string(),
                    format!("sandbox {quota} quota exhausted"),
                );
            }
        } else {
            assert!(matches!(
                deliver(binding, sequence).unwrap(),
                Import::Inserted(_)
            ));
        }
    }
    assert!(matches!(deliver(&a, 1).unwrap(), Import::Replay(_)));
    assert_eq!(db.get_unread_messages("owner").len(), 4);
    for (table, expected) in [
        ("events", 4),
        ("sandbox_inbox", 4),
        ("sandbox_outbox", 0),
        ("sandbox_rejected_head", 0),
    ] {
        let rows: i64 = db
            .conn()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, expected, "{table}");
    }
    let paced: i64 = db
        .conn()
        .query_row("SELECT sum(messages) FROM sandbox_pacing", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(paced, 4);
}

#[test]
fn ordinary_guest_send_uses_the_directory_and_replies_to_the_bound_host() {
    use clap::Parser;

    let root = tempfile::tempdir().unwrap();
    let guest_db = HcomDb::open_at(&root.path().join("guest.db")).unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    guest_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('host', 1)",
            [],
        )
        .unwrap();
    host_db
        .conn()
        .execute_batch("INSERT INTO instances (name, created_at) VALUES ('host', 2), ('other', 3);")
        .unwrap();
    let guest_store = Store::initialize(&guest_db).unwrap();
    let host_store = Store::initialize(&host_db).unwrap();
    let host = crate::identity::resolve_from_name(&host_db, "host").unwrap();
    let host_member = HostIdentity::capture(&host_db, &host).unwrap();
    let other = crate::identity::resolve_from_name(&host_db, "other").unwrap();
    let owner = HostIdentity::capture(&host_db, &other).unwrap();
    let team = host_store.create_team(Some(&owner)).unwrap();
    host_store
        .enroll_host(&team.id, Access::Host(&owner), &host_member)
        .unwrap();
    let worker = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&owner),
            "guest",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "guest",
                incarnation: guest_store.incarnation(),
            },
        )
        .unwrap();
    let binding = &worker.binding;
    let sibling = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&owner),
            "sibling",
            Tool::Codex,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "sibling",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap();
    let collision = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&owner),
            "host",
            Tool::Codex,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "alias-collision",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap();
    let local = LocalWorker {
        name: "host".into(),
        created_at: 1.0,
    };
    let mut guest_inbox = GuestInbox::new(&guest_db, binding, &local).unwrap();
    let snapshot = host_store.snapshot_directory(binding).unwrap().unwrap();
    let attached = guest_store.attach_bridge(binding, 1).unwrap();
    attached
        .write(|tx| guest_inbox.replace_directory(tx, Some(&snapshot)))
        .unwrap();

    let request = crate::sandbox::outgoing::queue(
        &host_db,
        &host,
        &worker,
        "test request",
        &crate::messages::MessageEnvelope {
            intent: Some(crate::messages::MessageIntent::Request),
            thread: Some("work".into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let now = now_epoch_i64();
    let work = host_store.next_pending(binding, now).unwrap().unwrap();
    let Imported::New(request_event) = apply(
        &guest_store,
        Receiver::Guest,
        binding,
        &work,
        &mut guest_inbox,
    ) else {
        panic!("expected guest inbox request");
    };
    let ctx = crate::shared::CommandContext {
        explicit_name: None,
        identity: Some(crate::identity::resolve_from_name(&guest_db, "host").unwrap()),
        go: true,
        identity_warning: None,
    };
    let send = |argv: &[&str]| {
        let mut args = crate::commands::send::SendArgs::try_parse_from(argv).unwrap();
        args.had_separator = true;
        crate::commands::send::cmd_send(&guest_db, &args, Some(&ctx))
    };
    let reference = request_event.to_string();
    let terminal = "received\u{1b}[31m\u{7}\u{7f}\u{9b}\r\n\tkeep \\u001b café";
    let escaped = "received\\u001b[31m\\u0007\\u007f\\u009b\\u000d\n\tkeep \\u001b café";
    assert_eq!(send(&["send", "--json", "@missing", "--", "wrong"]), 1);
    assert_eq!(send(&["send", "--json", "@ho$st", "--", terminal]), 1);
    let oversized = "\u{7}".repeat(42 * 1024);
    assert_eq!(send(&["send", "--json", "@host", "--", &oversized]), 1);
    assert_eq!(
        send(&[
            "send",
            "--json",
            "--reply-to",
            &reference,
            "@other",
            "--",
            "wrong"
        ]),
        1
    );
    assert_eq!(guest_db.get_last_event_id(), request_event);
    assert_eq!(
        send(&[
            "send",
            "--json",
            "--intent",
            "ack",
            "--reply-to",
            &reference,
            "@host",
            "--",
            terminal
        ]),
        0
    );
    let reply = guest_store.next_pending(binding, now).unwrap().unwrap();
    assert_eq!(reply.id.origin, binding.worker);
    assert_eq!(reply.payload.reply_to, Some(work.id.clone()));
    assert_eq!(reply.payload.thread.as_deref(), Some("work"));
    assert_eq!(reply.payload.text, escaped);
    assert_eq!(
        event(&guest_db, guest_db.get_last_event_id())["text"],
        escaped
    );

    let mut host_inbox = HostInbox::new(&host_db, &host_store, binding);
    let mut wrong = reply.payload.clone();
    wrong.target = "other".into();
    wrong.target_generation =
        Some(host_recipient_generation(host_db.conn(), "other", 3.0).unwrap());
    let wrong = Message::new(reply.id.clone(), wrong).unwrap();
    let rejected = host_store
        .import(Receiver::Host, binding, &wrong, now, |tx| {
            host_inbox.insert(tx, &wrong)
        })
        .unwrap_err();
    assert!(rejected.to_string().contains("between these participants"));
    let Imported::New(reply_event) = apply(
        &host_store,
        Receiver::Host,
        binding,
        &reply,
        &mut host_inbox,
    ) else {
        panic!("expected host inbox reply");
    };
    let data = event(&host_db, reply_event);
    assert_eq!(data["text"], escaped);
    assert_eq!(data["delivered_to"], json!(["host"]));
    assert_eq!(data["reply_to_local"], request.event_id);
    assert!(matches!(
        apply(
            &host_store,
            Receiver::Host,
            binding,
            &reply,
            &mut host_inbox
        ),
        Imported::Replay
    ));
    assert_eq!(host_db.get_last_event_id(), reply_event);
    assert!(
        host_store
            .next_pending(&collision.binding, now)
            .unwrap()
            .is_none()
    );

    assert_eq!(send(&["send", "--json", "@sibling", "--", "hello peer"]), 0);
    assert_eq!(
        guest_store.next_pending(binding, now).unwrap(),
        Some(reply.clone())
    );
    guest_store
        .acknowledge(binding, &reply.id, &reply.digest, now)
        .unwrap();
    let direct = guest_store.next_pending(binding, now).unwrap().unwrap();
    assert_eq!(direct.payload.target, sibling.binding.worker.worker);
    let Imported::New(forwarded) = apply(
        &host_store,
        Receiver::Host,
        binding,
        &direct,
        &mut host_inbox,
    ) else {
        panic!("expected sibling forwarding");
    };
    assert_eq!(
        event(&host_db, forwarded)["queued_to"],
        json!([direct.payload.target])
    );
    assert_eq!(
        host_store.next_pending(&sibling.binding, now).unwrap(),
        Some(direct.clone())
    );
    guest_db
        .conn()
        .execute(
            "UPDATE sandbox_outbox SET expires_at = ?1 WHERE sequence = ?2",
            params![now - 1, direct.id.sequence],
        )
        .unwrap();
    assert_eq!(send(&["send", "--json", "@host", "--", "after expiry"]), 0);
    assert_eq!(
        guest_store.delivery(&direct.id, now).unwrap(),
        Some(crate::sandbox::store::Delivery::Expired)
    );
    assert_eq!(
        guest_store
            .next_pending(binding, now)
            .unwrap()
            .unwrap()
            .payload
            .text,
        "after expiry"
    );
    host_db
        .conn()
        .execute(
            "UPDATE instances SET created_at = 4 WHERE name = 'host'",
            [],
        )
        .unwrap();
    let replacement = crate::identity::resolve_from_name(&host_db, "host").unwrap();
    let replacement = HostIdentity::capture(&host_db, &replacement).unwrap();
    host_store
        .enroll_host(&team.id, Access::Host(&owner), &replacement)
        .unwrap();
    let snapshot = host_store.snapshot_directory(binding).unwrap().unwrap();
    let attached = guest_store.attach_bridge(binding, 2).unwrap();
    attached
        .write(|tx| guest_inbox.replace_directory(tx, Some(&snapshot)))
        .unwrap();
    let before = guest_db.get_last_event_id();
    assert_eq!(
        send(&[
            "send",
            "--json",
            "--reply-to",
            &reference,
            "@host",
            "--",
            "stale reply"
        ]),
        1
    );
    assert_eq!(guest_db.get_last_event_id(), before);
}

fn broadcast_msg(origin: Origin, sequence: i64, text: &str) -> Message {
    Message::new(
        MessageId { origin, sequence },
        MessagePayload {
            assigned_result: false,
            expects_result: false,
            validation: Vec::new(),
            artifact: None,
            result: None,
            conversation: None,
            target: String::new(),
            target_generation: None,
            sender_routing_generation: None,
            broadcast: true,
            thread: None,
            reply_to: None,
            intent: Intent::Inform,
            text: text.into(),
        },
    )
    .unwrap()
}

fn deliver_all(
    from: &mut super::super::peer::Peer<'_, '_>,
    to: &mut super::super::peer::Peer<'_, '_>,
    inbox: &mut impl Inbound,
) {
    let mut bytes = Vec::new();
    while from.write_step(&mut bytes).unwrap() {}
    let mut input = bytes.as_slice();
    while !input.is_empty() {
        to.read_step(&mut input, inbox).unwrap();
    }
}

fn wake_listener(db: &HcomDb, name: &str, kind: &str) -> std::net::TcpListener {
    let socket = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    socket.set_nonblocking(true).unwrap();
    db.upsert_notify_endpoint(name, kind, socket.local_addr().unwrap().port())
        .unwrap();
    socket
}

fn run_cmd_send(db: &HcomDb, actor: &str, argv: &[&str]) -> i32 {
    use clap::Parser;
    let ctx = crate::shared::CommandContext {
        explicit_name: None,
        identity: Some(crate::identity::resolve_from_name(db, actor).unwrap()),
        go: true,
        identity_warning: None,
    };
    let mut args = crate::commands::send::SendArgs::try_parse_from(argv).unwrap();
    args.had_separator = true;
    crate::commands::send::cmd_send(db, &args, Some(&ctx))
}

struct GuestNode {
    db: HcomDb,
    worker: crate::sandbox::directory::Worker,
    local: LocalWorker,
}

impl GuestNode {
    fn new(
        dir: &std::path::Path,
        file: &str,
        host_store: &Store<'_>,
        team: &str,
        access: Access<'_>,
        alias: &str,
        created_at: f64,
    ) -> Self {
        let db = HcomDb::open_at(&dir.join(file)).unwrap();
        db.conn()
            .execute(
                "INSERT INTO instances (name, created_at, last_event_id) VALUES ('guest', ?, 0)",
                [created_at],
            )
            .unwrap();
        let store = Store::initialize(&db).unwrap();
        let worker = host_store
            .reserve_worker(
                team,
                access,
                alias,
                Tool::Claude,
                Placement {
                    gateway: "gateway",
                    workspace: "default",
                    sandbox: alias,
                    incarnation: store.incarnation(),
                },
            )
            .unwrap();
        let local = LocalWorker {
            name: "guest".into(),
            created_at,
        };
        let mut inbox = GuestInbox::new(&db, &worker.binding, &local).unwrap();
        let snapshot = host_store.snapshot_directory(&worker.binding).unwrap();
        store
            .attach_bridge(&worker.binding, 1)
            .unwrap()
            .write(|tx| inbox.replace_directory(tx, snapshot.as_deref()))
            .unwrap();
        Self { db, worker, local }
    }

    fn store(&self) -> Store<'_> {
        Store::initialize(&self.db).unwrap()
    }

    fn inbox(&self) -> GuestInbox<'_> {
        GuestInbox::new(&self.db, &self.worker.binding, &self.local).unwrap()
    }

    fn refresh_directory(&self, host_store: &Store<'_>, epoch: i64) {
        let mut inbox = self.inbox();
        let snapshot = host_store.snapshot_directory(&self.worker.binding).unwrap();
        self.store()
            .attach_bridge(&self.worker.binding, epoch)
            .unwrap()
            .write(|tx| inbox.replace_directory(tx, snapshot.as_deref()))
            .unwrap();
    }
}

#[test]
fn guest_terminal_failure_is_observed_without_provider_details() {
    let root = tempfile::tempdir().unwrap();
    let host = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    let store = Store::initialize(&host).unwrap();
    let team = store.create_team(None).unwrap();
    let access = Access::Controller(team.external_controller.as_ref().unwrap());
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &store,
        &team.id,
        access,
        "worker",
        1.0,
    );

    for (context, expected) in [
        (None, Activity::Inactive),
        (Some("start"), Activity::Inactive),
        (Some("failure:authentication_failed"), Activity::Error),
        (Some("failure:rate_limit"), Activity::Error),
    ] {
        guest
            .store()
            .write(|tx| {
                tx.execute(
                "UPDATE instances SET status = 'inactive', status_context = ? WHERE name = 'guest'",
                [context],
            )?;
                assert_eq!(guest.inbox().observe(tx, None)?, (false, Some(expected)));
                Ok(())
            })
            .unwrap();
    }
}

fn bridge_step(
    host_store: &Store<'_>,
    guest: &GuestNode,
    epoch: i64,
    host_inbox: &mut HostInbox<'_, '_>,
    drop_after_first: bool,
    from_host: bool,
) {
    use super::super::peer::Peer;
    let mut host_peer = Peer::new(
        host_store,
        &guest.worker.binding,
        epoch,
        Receiver::Host,
        None,
        Default::default(),
        host_store
            .snapshot_directory(&guest.worker.binding)
            .unwrap(),
    )
    .unwrap();
    let guest_store = guest.store();
    let mut guest_peer = Peer::new(
        &guest_store,
        &guest.worker.binding,
        epoch,
        Receiver::Guest,
        None,
        Default::default(),
        None,
    )
    .unwrap();
    let mut guest_inbox = guest.inbox();
    deliver_all(&mut host_peer, &mut guest_peer, &mut guest_inbox);
    deliver_all(&mut guest_peer, &mut host_peer, host_inbox);
    loop {
        if from_host {
            if !host_peer.poll_outbox().unwrap() {
                break;
            }
            deliver_all(&mut host_peer, &mut guest_peer, &mut guest_inbox);
            if drop_after_first {
                assert!(guest_peer.receipt_pending());
                break;
            }
            deliver_all(&mut guest_peer, &mut host_peer, host_inbox);
        } else {
            if !guest_peer.poll_outbox().unwrap() {
                break;
            }
            deliver_all(&mut guest_peer, &mut host_peer, host_inbox);
            if drop_after_first {
                assert!(host_peer.receipt_pending());
                break;
            }
            deliver_all(&mut host_peer, &mut guest_peer, &mut guest_inbox);
        }
    }
}

#[test]
fn initial_prompt_needs_durable_private_reservation_before_bootstrap() {
    use super::super::{GuestManifest, initial_prompt};
    use crate::sandbox::{admission::Limits, store::Delivery};

    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1), ('provisioner', 2)",
            [],
        )
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "owner").unwrap();
    let owner = HostIdentity::capture(&db, &identity).unwrap();
    let provisioner = HostIdentity::capture(
        &db,
        &crate::identity::resolve_from_name(&db, "provisioner").unwrap(),
    )
    .unwrap();
    let host = Store::initialize(&db).unwrap();
    let team = host.create_team(Some(&owner)).unwrap();
    host.enroll_host(&team.id, Access::Host(&owner), &provisioner)
        .unwrap();
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host,
        &team.id,
        Access::Host(&provisioner),
        "worker",
        2.0,
    );
    let binding = &guest.worker.binding;
    let guest_store = guest.store();
    let target = format!("@{}", binding.worker.worker);
    let request = |actor: &str, prompt: &str| {
        run_cmd_send(
            &db,
            actor,
            &[
                "send",
                "--json",
                "--hcom-initial",
                "--thread",
                "initial-work",
                &target,
                "--",
                prompt,
            ],
        )
    };
    let text = "Initial prompt\nwith a second line";
    assert_eq!(
        request("owner", text),
        1,
        "an enrolled host other than the reserving actor cannot claim the slot"
    );
    let run_key = serde_json::to_string(&(&binding.sandbox, &binding.worker.generation)).unwrap();
    let limit = Limits::default().run.messages;
    db.conn()
        .execute(
            "INSERT INTO sandbox_usage VALUES ('run', ?, ?, 0)",
            params![run_key, limit - 1],
        )
        .unwrap();
    assert_eq!(
        request("provisioner", text),
        1,
        "the host cannot reserve both the request and its final"
    );
    assert_eq!(db.get_last_event_id(), 0);
    let assignments = || {
        db.conn()
            .query_row("SELECT count(*) FROM sandbox_initial_requests", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert_eq!(assignments(), 0);
    db.conn()
        .execute("DELETE FROM sandbox_usage WHERE scope = 'run'", [])
        .unwrap();
    assert_eq!(request("provisioner", text), 0);
    let host_event = db.get_last_event_id();
    db.conn()
        .execute(
            "UPDATE sandbox_usage SET messages = ? WHERE scope = 'run'",
            [limit],
        )
        .unwrap();
    assert_eq!(
        request("provisioner", text),
        0,
        "an exact retry returns the committed reservation"
    );
    assert_eq!(request("provisioner", "Changed initial prompt"), 1);
    let expires_at: i64 = db
        .conn()
        .query_row(
            "SELECT expires_at FROM sandbox_outbox WHERE event_id = ?",
            [host_event],
            |row| row.get(0),
        )
        .unwrap();
    db.conn()
        .execute(
            "UPDATE sandbox_outbox SET expires_at = 0 WHERE event_id = ?",
            [host_event],
        )
        .unwrap();
    assert_eq!(
        request("provisioner", text),
        1,
        "the delivery window elapsed"
    );
    host.expire_pending(now_epoch_i64()).unwrap();
    assert_eq!(request("provisioner", text), 1, "expiry was recorded");
    db.conn()
        .execute(
            "UPDATE sandbox_outbox SET rejected = 1 WHERE event_id = ?",
            [host_event],
        )
        .unwrap();
    assert_eq!(
        request("provisioner", text),
        1,
        "the guest declined the assignment"
    );
    db.conn()
        .execute(
            "UPDATE sandbox_outbox SET accepted = 0, rejected = 0, expires_at = ?
             WHERE event_id = ?",
            params![expires_at, host_event],
        )
        .unwrap();
    assert_eq!(assignments(), 1);
    assert_eq!(db.get_last_event_id(), host_event);

    let now = now_epoch_i64();
    let message = host.next_pending(binding, now).unwrap().unwrap();
    assert_eq!(message.id.sequence, 1);
    assert_eq!(event(&db, host_event)["_sandbox"]["initial_prompt"], true);
    let mut manifest = GuestManifest {
        binding: binding.clone(),
        database: root.path().join("guest.db"),
        local_worker: Some(LocalWorker {
            name: guest.local.name.clone(),
            created_at: guest.local.created_at,
        }),
        startup_key: Some([1; 32]),
        initial_request: Some(message.id.clone()),
    };
    assert!(initial_prompt(&guest_store, &guest.db, &manifest).is_err());
    let mut host_inbox = HostInbox::new(&db, &host, binding);
    bridge_step(&host, &guest, 2, &mut host_inbox, true, true);
    let bootstrap = initial_prompt(&guest_store, &guest.db, &manifest).unwrap();
    assert_eq!(bootstrap.initial_request, message.id);
    assert_eq!(bootstrap.requester, "provisioner");
    assert_eq!(bootstrap.thread, "initial-work");
    assert!(
        bootstrap
            .prompt
            .starts_with("Initial prompt\nwith a second line\n\n")
    );
    assert!(
        bootstrap
            .prompt
            .contains(&format!("--reply-to {}", bootstrap.request_event))
    );
    assert_eq!(bootstrap.request_event, guest.db.get_last_event_id());
    assert_eq!(
        host.delivery(&message.id, now).unwrap(),
        Some(Delivery::Pending)
    );
    bridge_step(&host, &guest, 3, &mut host_inbox, false, true);
    assert_eq!(
        initial_prompt(&guest_store, &guest.db, &manifest)
            .unwrap()
            .request_event,
        bootstrap.request_event
    );
    assert_eq!(guest.db.get_last_event_id(), bootstrap.request_event);

    manifest.local_worker.as_mut().unwrap().created_at += 1.0;
    assert!(initial_prompt(&guest_store, &guest.db, &manifest).is_err());
    manifest.local_worker.as_mut().unwrap().created_at = guest.local.created_at;
    manifest.initial_request.as_mut().unwrap().sequence += 1;
    assert!(initial_prompt(&guest_store, &guest.db, &manifest).is_err());
    manifest.initial_request = Some(message.id);

    assert_eq!(
        run_cmd_send(
            &guest.db,
            "guest",
            &[
                "send",
                "--json",
                "@provisioner",
                "--result",
                "completed",
                "--reply-to",
                &bootstrap.request_event.to_string(),
                "--",
                "Initial request completed",
            ]
        ),
        0
    );
    assert!(
        initial_prompt(&guest_store, &guest.db, &manifest).is_err(),
        "a queued final means this initial assignment has already been used"
    );
    bridge_step(&host, &guest, 4, &mut host_inbox, false, false);
    assert_eq!(
        event(&db, db.get_last_event_id())["reply_to_local"],
        host_event
    );
    assert_eq!(
        event(&db, db.get_last_event_id())["_sandbox"]["result"],
        "completed"
    );
}

#[test]
fn peer_artifact_authorization_fences_team_repository_and_generation_and_survives_replay() {
    use super::super::peer::Peer;
    use crate::sandbox::{artifact_requests::GuestRequestAction, controller::RunState};

    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    let host = Store::initialize(&db).unwrap();
    let team = host.create_team(None).unwrap();
    let outside = host.create_team(None).unwrap();
    let guest = |label: &str, team: &crate::sandbox::directory::Team| {
        GuestNode::new(
            root.path(),
            &format!("{label}.db"),
            &host,
            &team.id,
            Access::Controller(team.external_controller.as_ref().unwrap()),
            label,
            1.0,
        )
    };
    let source = guest("source", &team);
    let destination = guest("destination", &team);
    let wrong_repo = guest("wrongrepo", &team);
    let outsider = guest("outsider", &outside);
    let base = "b".repeat(40);
    let result = "c".repeat(40);
    let transfer = "d".repeat(64);
    for (guest, repo) in [
        (&source, "repo"),
        (&destination, "repo"),
        (&wrong_repo, "other"),
        (&outsider, "repo"),
    ] {
        let generation = &guest.worker.binding.worker.generation;
        db.conn()
            .execute(
                "INSERT INTO sandbox_launch_snapshots VALUES (?, ?, ?, ?)",
                params![generation, repo, base, "e".repeat(64)],
            )
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO sandbox_controller_routes VALUES (?, '{}')",
                [generation],
            )
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO sandbox_controller_work VALUES (?, 'running', 0)",
                [generation],
            )
            .unwrap();
    }
    let source_route = serde_json::to_string(&source.worker.binding).unwrap();
    db.conn()
        .execute(
            "INSERT INTO sandbox_result_requests (request, route, requester, requester_generation,
            thread, request_event, final_event, outcome)
         VALUES ('fixture', ?, 'host', 'host', 'work', 1, 2, 'completed')",
            [&source_route],
        )
        .unwrap();
    db.conn()
        .execute(
            "INSERT INTO sandbox_result_artifacts (request, route, required, transfer_id)
         VALUES ('fixture', ?, 1, ?)",
            params![source_route, transfer],
        )
        .unwrap();
    let base_bytes = b"# v2 git bundle\n".to_vec();
    let base_file = root.path().join("verified-base.bundle");
    std::fs::write(&base_file, &base_bytes).unwrap();
    let result_bytes = vec![3; crate::sandbox::protocol::ARTIFACT_CHUNK_BYTES as usize + 5];
    db.conn()
        .execute(
            "INSERT INTO sandbox_verified_bundles
                (id, request, route, base_commit, result_commit, sha256,
                 base_bundle, base_bundle_path, base_bytes, base_sha256, result_bundle)
             VALUES (?, 'fixture', ?, ?, ?, ?, NULL, ?, ?, ?, ?)",
            params![
                transfer,
                source_route,
                base,
                result,
                "f".repeat(64),
                base_file.to_str().unwrap(),
                base_bytes.len() as i64,
                "e".repeat(64),
                result_bytes
            ],
        )
        .unwrap();
    host.retire_worker(
        Access::Controller(team.external_controller.as_ref().unwrap()),
        &source.worker.binding,
    )
    .unwrap();

    let authorize = |guest: &GuestNode, epoch: i64, lose_response: bool| {
        let binding = &guest.worker.binding;
        let mut upstream = Peer::new(
            &host,
            binding,
            epoch,
            Receiver::Host,
            None,
            Default::default(),
            host.snapshot_directory(binding).unwrap(),
        )
        .unwrap();
        let store = guest.store();
        let mut worker = Peer::new(
            &store,
            binding,
            epoch,
            Receiver::Guest,
            None,
            Default::default(),
            None,
        )
        .unwrap();
        let mut guest_inbox = guest.inbox();
        let mut host_inbox = HostInbox::new(&db, &host, binding);
        deliver_all(&mut upstream, &mut worker, &mut guest_inbox);
        deliver_all(&mut worker, &mut upstream, &mut host_inbox);
        assert!(worker.poll_artifact_request().unwrap());
        assert!(
            !worker.poll_artifact_request().unwrap(),
            "one credit per request"
        );
        deliver_all(&mut worker, &mut upstream, &mut host_inbox);
        if !lose_response {
            deliver_all(&mut upstream, &mut worker, &mut guest_inbox);
        }
    };
    let state = |guest: &GuestNode, transfer: &str, enqueue| {
        let identity = crate::identity::resolve_from_name(&guest.db, "guest").unwrap();
        guest
            .store()
            .guest_artifact_request(
                &identity,
                transfer,
                if enqueue {
                    GuestRequestAction::Request
                } else {
                    GuestRequestAction::Status
                },
            )
            .unwrap()
    };
    assert_eq!(state(&destination, &transfer, true), "pending");
    assert!(
        host.attach_bridge(&destination.worker.binding, 1)
            .unwrap()
            .fetch_artifact_chunk(&destination.worker.binding, &transfer, 0)
            .unwrap()
            .is_none()
    );
    authorize(&destination, 2, true);
    assert_eq!(state(&destination, &transfer, false), "pending");
    let stale = host.attach_bridge(&destination.worker.binding, 3).unwrap();
    authorize(&destination, 4, false);
    assert!(
        stale
            .authorize_artifact_request(&destination.worker.binding, &transfer)
            .is_err()
    );
    assert_eq!(state(&destination, &transfer, false), "authorized");
    assert_eq!(state(&destination, &transfer, true), "authorized");

    for guest in [&wrong_repo, &outsider] {
        assert_eq!(state(guest, &transfer, true), "pending");
        authorize(guest, 2, false);
        assert_eq!(state(guest, &transfer, false), "denied");
        assert!(
            host.attach_bridge(&guest.worker.binding, 3)
                .unwrap()
                .fetch_artifact_chunk(&guest.worker.binding, &transfer, 0)
                .unwrap()
                .is_none()
        );
    }
    let missing = "0".repeat(64);
    assert_eq!(state(&destination, &missing, true), "pending");
    authorize(&destination, 5, false);
    assert_eq!(state(&destination, &missing, false), "denied");
    assert_eq!(state(&destination, &missing, true), "pending");
    authorize(&destination, 6, false);
    assert_eq!(state(&destination, &missing, false), "denied");
    authorize(&destination, 7, false);
    assert_eq!(state(&destination, &transfer, false), "receiving");
    let generation = &destination.worker.binding.worker.generation;
    host.set_run_work(generation, RunState::Stopped, false)
        .unwrap();
    authorize(&destination, 8, false);
    assert_eq!(state(&destination, &transfer, false), "interrupted");
    assert_eq!(state(&destination, &transfer, true), "pending");
    host.set_run_work(generation, RunState::Running, false)
        .unwrap();
    authorize(&destination, 9, false);
    assert_eq!(state(&destination, &transfer, false), "receiving");
    authorize(&destination, 10, true);
    assert_eq!(
        destination
            .store()
            .pending_artifact_request(&destination.worker.binding)
            .unwrap()
            .unwrap()
            .offset,
        Some(base_bytes.len() as u64)
    );
    authorize(&destination, 11, false);
    authorize(&destination, 12, false);
    assert_eq!(state(&destination, &transfer, false), "received");
    let checked: Vec<u8> = destination
        .db
        .conn()
        .query_one(
            "SELECT data FROM sandbox_guest_artifact_chunks WHERE offset = ?",
            [base_bytes.len() as i64],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(checked, result_bytes[..checked.len()]);
    assert!(
        destination
            .store()
            .pending_artifact_request(&destination.worker.binding)
            .unwrap()
            .is_none()
    );
    let identity = crate::identity::resolve_from_name(&destination.db, "guest").unwrap();
    assert_eq!(
        destination
            .store()
            .guest_artifact_request(&identity, &transfer, GuestRequestAction::Refetch)
            .unwrap(),
        "pending",
    );
    let chunks: i64 = destination
        .db
        .conn()
        .query_row(
            "SELECT count(*) FROM sandbox_guest_artifact_chunks",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(chunks, 0);
    assert_eq!(state(&wrong_repo, &transfer, true), "pending");
    wrong_repo
        .db
        .conn()
        .execute("DELETE FROM instances WHERE name = 'guest'", [])
        .unwrap();
    assert!(
        wrong_repo
            .store()
            .pending_artifact_request(&wrong_repo.worker.binding)
            .is_err()
    );
    assert_eq!(
        db.conn()
            .query_row(
                "SELECT destination FROM sandbox_artifact_grants",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        destination.worker.binding.worker.generation,
    );
    host.retire_worker(
        Access::Controller(team.external_controller.as_ref().unwrap()),
        &destination.worker.binding,
    )
    .unwrap();
    assert!(
        host.attach_bridge(&destination.worker.binding, 13).is_err(),
        "retired destination cannot request the bundle again"
    );
    assert_eq!(
        db.conn()
            .query_row("SELECT count(*) FROM sandbox_artifact_grants", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap(),
        0,
    );
}

#[test]
fn sandbox_result_wait_uses_only_the_exact_durable_report() {
    use crate::commands::events::{EventsArgs, cmd_events};
    use crate::sandbox::{ReportState, ReportWait, controller::RunState};
    use clap::Parser;

    let root = tempfile::tempdir().unwrap();
    let host_path = root.path().join("host.db");
    let db = HcomDb::open_at(&host_path).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1), ('other', 2)",
            [],
        )
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "owner").unwrap();
    let owner = HostIdentity::capture(&db, &identity).unwrap();
    let host = Store::initialize(&db).unwrap();
    let team = host.create_team(Some(&owner)).unwrap();
    let other = crate::identity::resolve_from_name(&db, "other").unwrap();
    host.enroll_host(
        &team.id,
        Access::Host(&owner),
        &HostIdentity::capture(&db, &other).unwrap(),
    )
    .unwrap();
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host,
        &team.id,
        Access::Host(&owner),
        "worker",
        2.0,
    );
    let binding = &guest.worker.binding;
    let target = format!("@{}", binding.worker.worker);
    let assign = || {
        assert_eq!(
            run_cmd_send(
                &db,
                "owner",
                &[
                    "send", "--intent", "request", "--thread", "work", &target, "--", "do work",
                ]
            ),
            0
        );
    };
    let run_wait = |db: &HcomDb, after: i64| {
        let args = EventsArgs::try_parse_from([
            "events",
            "--wait",
            "0",
            "--after-id",
            &after.to_string(),
            "--thread",
            "work",
            "--result-from",
            &binding.worker.worker,
        ])
        .unwrap();
        let ctx = crate::shared::CommandContext {
            explicit_name: None,
            identity: Some(identity.clone()),
            go: true,
            identity_warning: None,
        };
        cmd_events(db, &args, Some(&ctx))
    };

    let cursor = db.get_last_event_id();
    assign();
    let first_request_event = db.get_last_event_id();
    db.conn()
        .execute("DROP TABLE sandbox_result_artifacts", [])
        .unwrap();
    let wait = ReportWait::resolve(&db, &binding.worker.worker, "work", cursor, Some(&identity))
        .unwrap()
        .unwrap();
    assert!(
        ReportWait::resolve(&db, &binding.worker.worker, "work", cursor, Some(&other)).is_err()
    );
    let mut inbox = HostInbox::new(&db, &host, binding);
    bridge_step(&host, &guest, 2, &mut inbox, false, true);
    let guest_request = guest.db.get_last_event_id().to_string();
    assert_eq!(
        run_cmd_send(
            &guest.db,
            "guest",
            &[
                "send",
                "@owner",
                "--reply-to",
                &guest_request,
                "--",
                "progress only",
            ]
        ),
        0
    );
    bridge_step(&host, &guest, 3, &mut inbox, false, false);
    assert_eq!(run_wait(&db, cursor), 1);

    let generation = &binding.worker.generation;
    host.set_run_work(generation, RunState::Unknown, false)
        .unwrap();
    assert_eq!(run_wait(&db, cursor), 1);

    // A local recovery path would inspect this lifecycle snapshot. Sandbox
    // waits have no transcript reader and the host report stays unresolved.
    let worker = db.get_instance(&binding.worker.worker).unwrap().unwrap();
    db.insert_event_row(
        "life",
        &binding.worker.worker,
        &json!({
            "action": "stopped",
            "snapshot": {
                "created_at": worker["created_at"],
                "tool": "claude",
                "transcript_path": root.path().join("inaccessible.jsonl"),
            }
        }),
        None,
    )
    .unwrap();
    host.set_run_work(generation, RunState::Stopped, false)
        .unwrap();
    assert_eq!(
        run_wait(&db, cursor),
        crate::core::result_wait::RESULT_UNAVAILABLE_EXIT
    );
    assert!(matches!(wait.poll(&db).unwrap(), ReportState::Missing));

    host.set_run_work(generation, RunState::Running, false)
        .unwrap();
    assert_eq!(
        run_cmd_send(
            &guest.db,
            "guest",
            &[
                "send",
                "@owner",
                "--reply-to",
                &guest_request,
                "--result",
                "completed",
                "--",
                "durable final",
            ]
        ),
        0
    );
    bridge_step(&host, &guest, 4, &mut inbox, false, false);
    let final_event = db.get_last_event_id();
    let reopened = HcomDb::open_at(&host_path).unwrap();
    assert_eq!(run_wait(&reopened, cursor), 0);
    let ReportState::Accepted(report) = wait.poll(&reopened).unwrap() else {
        panic!("durable sandbox result missing after reopening the database");
    };
    assert_eq!(report["id"], final_event);
    assert_eq!(report["data"]["reply_to_local"], first_request_event);
    assert_eq!(report["data"]["message"], "durable final");

    assign();
    assert_eq!(run_wait(&reopened, cursor), 1, "ambiguous request window");
    assert_eq!(
        run_wait(&reopened, final_event),
        1,
        "the later assignment still needs a report"
    );
    let now = now_epoch_i64();
    let rejected = host.next_pending(binding, now).unwrap().unwrap();
    host.decline_delivery(binding, &rejected.id, &rejected.digest, now)
        .unwrap();
    assert_eq!(
        run_wait(&reopened, final_event),
        crate::core::result_wait::RESULT_UNAVAILABLE_EXIT,
        "the exact decline ends the wait while the worker is still running"
    );
    assert!(matches!(
        wait.poll(&reopened).unwrap(),
        ReportState::Accepted(_)
    ));
    let replacement = root.path().join("replacement.db");
    drop(HcomDb::open_at(&replacement).unwrap());
    std::fs::rename(replacement, &host_path).unwrap();
    assert!(matches!(
        wait.poll(&reopened),
        Err(error) if error.to_string().contains("database was replaced")
    ));
}

#[test]
fn required_artifacts_gate_the_durable_report_and_worker_retirement() {
    exercise_required_artifacts(None);
}

#[test]
fn snapshot_bound_artifact_report_requires_an_authenticated_descriptor_naming_the_base() {
    exercise_required_artifacts(Some("fixture-repo"));
}

fn exercise_required_artifacts(repository_id: Option<&str>) {
    use crate::commands::events::{EventsArgs, cmd_events};
    use crate::sandbox::protocol::ValidationClaim;
    use crate::sandbox::{ReportState, ReportWait, controller::RunState};
    use clap::Parser;

    let root = tempfile::tempdir().unwrap();
    let host_path = root.path().join("host.db");
    let db = HcomDb::open_at(&host_path).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1), ('outsider', 2)",
            [],
        )
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "owner").unwrap();
    let owner = HostIdentity::capture(&db, &identity).unwrap();
    let outsider = HostIdentity::capture(
        &db,
        &crate::identity::resolve_from_name(&db, "outsider").unwrap(),
    )
    .unwrap();
    let host = Store::initialize(&db).unwrap();
    let access = Access::Host(&owner);
    let team = host.create_team(Some(&owner)).unwrap();
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host,
        &team.id,
        access,
        "worker",
        2.0,
    );
    let binding = &guest.worker.binding;
    let target = format!("@{}", binding.worker.worker);
    let mut inbox = HostInbox::new(&db, &host, binding);
    let descriptor = json!({
        "base_commit": "a".repeat(40), "result_commit": "b".repeat(40),
        "bytes": 100, "sha256": "c".repeat(64),
    });
    if let Some(repository_id) = repository_id {
        // Controller tests cover freezing this record alongside the bridge plan.
        db.conn()
            .execute(
                "INSERT INTO sandbox_launch_snapshots VALUES (?, ?, ?, ?)",
                params![
                    binding.worker.generation,
                    repository_id,
                    descriptor["base_commit"].as_str().unwrap(),
                    "d".repeat(64)
                ],
            )
            .unwrap();
    }
    let claim = descriptor.to_string();
    let worker_validation = json!({
        "commit": descriptor["result_commit"],
        "environment": "worker-vm",
        "summary": "worker checks",
    });
    let supplied_validation = worker_validation.to_string();
    let host_validation = ValidationClaim {
        commit: descriptor["result_commit"].as_str().unwrap().into(),
        environment: "host-fixture".into(),
        summary: "independent checks".into(),
    };
    for (step, policy) in [(2, "none"), (7, "required")] {
        let cursor = db.get_last_event_id();
        let wait_args = EventsArgs::try_parse_from([
            "events",
            "--wait",
            "0",
            "--after-id",
            &cursor.to_string(),
            "--thread",
            "work",
            "--result-from",
            &binding.worker.worker,
        ])
        .unwrap();
        assert_eq!(
            run_cmd_send(
                &db,
                "owner",
                &[
                    "send",
                    "--intent",
                    "request",
                    "--thread",
                    "work",
                    "--result-artifacts",
                    policy,
                    &target,
                    "--",
                    "do work",
                ]
            ),
            0
        );
        let request_event = db.get_last_event_id();
        let wait =
            ReportWait::resolve(&db, &binding.worker.worker, "work", cursor, Some(&identity))
                .unwrap()
                .unwrap();
        bridge_step(&host, &guest, step, &mut inbox, false, true);
        let guest_request = guest.db.get_last_event_id().to_string();
        let submit = |artifact: Option<&str>| {
            let mut args = vec![
                "send",
                "@owner",
                "--reply-to",
                &guest_request,
                "--result",
                "completed",
                "--result-validation",
                &supplied_validation,
            ];
            if let Some(artifact) = artifact {
                args.extend(["--result-artifact", artifact]);
            }
            args.extend(["--", "report"]);
            assert_eq!(run_cmd_send(&guest.db, "guest", &args), 0);
        };
        let rejection_notices = || -> i64 {
            guest
                .db
                .conn()
                .query_row(
                    "SELECT COUNT(*) FROM events WHERE type = 'message'
                     AND json_extract(data, '$.from') = 'hcom'
                     AND json_extract(data, '$.text') LIKE '@guest The host rejected your final report%'",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
        };
        let mut epoch = step + 1;
        if policy == "none" {
            submit(Some(&claim));
            bridge_step(&host, &guest, epoch, &mut inbox, false, false);
            assert_eq!(
                db.get_last_event_id(),
                request_event,
                "host rejects an unsolicited artifact"
            );
            assert_eq!(
                rejection_notices(),
                1,
                "the guest worker learns of the rejection"
            );
            epoch += 1;
        }
        if policy == "required" && repository_id.is_some() {
            let mut wrong_base = descriptor.clone();
            wrong_base["base_commit"] = json!("d".repeat(40));
            let wrong_base = wrong_base.to_string();
            let notices_before = rejection_notices();
            for (rejected, artifact) in [None, Some(wrong_base.as_str())].into_iter().enumerate() {
                submit(artifact);
                bridge_step(&host, &guest, epoch, &mut inbox, false, false);
                assert_eq!(db.get_last_event_id(), request_event);
                assert!(matches!(wait.poll(&db).unwrap(), ReportState::Pending));
                assert_eq!(rejection_notices(), notices_before + rejected as i64 + 1);
                epoch += 1;
            }
        }
        submit((policy == "required").then_some(claim.as_str()));
        bridge_step(&host, &guest, epoch, &mut inbox, true, false);
        let final_event = db.get_last_event_id();
        let reopened = HcomDb::open_at(&host_path).unwrap();
        bridge_step(&host, &guest, epoch + 1, &mut inbox, false, false);
        assert_eq!(
            reopened.get_last_event_id(),
            final_event,
            "lost receipt must not republish"
        );

        if policy == "none" {
            let ReportState::Accepted(report) = wait.poll(&reopened).unwrap() else {
                panic!("analysis-only report should complete immediately");
            };
            assert_eq!(
                report["data"]["_sandbox"]["artifacts"]["state"],
                "not_required"
            );
            assert_eq!(cmd_events(&reopened, &wait_args, None), 0);
            continue;
        }
        host.set_run_work(&binding.worker.generation, RunState::Stopped, false)
            .unwrap();
        let ReportState::ArtifactsPending(report) = wait.poll(&reopened).unwrap() else {
            panic!("accepted report must wait for required artifacts");
        };
        assert!(
            host.record_validation(&owner, "fixture-transfer", &host_validation)
                .is_err()
        );
        let worker_evidence = json!({ "source": "worker_reported", "claims": [worker_validation] });
        assert_eq!(report["data"]["_sandbox"]["validation"], worker_evidence);
        assert!(report["data"]["_sandbox"].get("host_validation").is_none());
        let saved: String = reopened
            .conn()
            .query_one(
                "SELECT descriptor FROM sandbox_reported_artifacts WHERE report_event = ?",
                [final_event],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&saved).unwrap(), descriptor);
        assert_eq!(
            report["data"]["_sandbox"]["reported_artifact"]["source"],
            "worker_reported"
        );
        assert_eq!(
            report["data"]["_sandbox"]["reported_artifact"]["descriptor"],
            descriptor
        );
        assert_eq!(report["id"], final_event);
        assert_eq!(report["data"]["reply_to_local"], request_event);
        assert_eq!(cmd_events(&reopened, &wait_args, None), 1);
        assert!(host.retire_worker(access, binding).is_err());
        assert!(
            host.record_validation(&owner, "fixture-transfer", &host_validation)
                .is_err()
        );

        // Stand in for the host bundle collector that will own these writes.
        let settle = |transfer: Option<&str>, failure: Option<&str>| {
            assert_eq!(
                reopened
                    .conn()
                    .execute(
                        "UPDATE sandbox_result_artifacts SET transfer_id = ?1, failure = ?2
                 WHERE (request, route) = (SELECT request, route FROM sandbox_result_requests
                                          WHERE request_event = ?3)",
                        params![transfer, failure, request_event],
                    )
                    .unwrap(),
                1
            );
        };
        settle(None, Some("fixture collection failed"));
        let ReportState::ArtifactsFailed(report) = wait.poll(&reopened).unwrap() else {
            panic!("required transfer failure must prevent successful handoff");
        };
        assert_eq!(report["id"], final_event);
        assert_eq!(
            cmd_events(&reopened, &wait_args, None),
            crate::core::result_wait::RESULT_UNAVAILABLE_EXIT
        );
        assert!(host.retire_worker(access, binding).is_err());

        settle(Some("fixture-transfer"), None);
        assert!(matches!(
            wait.poll(&reopened).unwrap(),
            ReportState::ArtifactsFailed(_)
        ));
        assert!(host.retire_worker(access, binding).is_err());
        reopened
            .conn()
            .execute(
                "INSERT INTO sandbox_verified_bundles
                (id, request, route, base_commit, result_commit, sha256, base_bundle, result_bundle)
             SELECT 'fixture-transfer', request, route, ?2, ?3, ?4, x'01', x'02'
             FROM sandbox_result_requests WHERE request_event = ?1",
                params![
                    request_event,
                    descriptor["base_commit"].as_str().unwrap(),
                    descriptor["result_commit"].as_str().unwrap(),
                    descriptor["sha256"].as_str().unwrap()
                ],
            )
            .unwrap();
        assert!(
            host.record_validation(&outsider, "fixture-transfer", &host_validation)
                .is_err()
        );
        let wrong_commit = ValidationClaim {
            commit: descriptor["base_commit"].as_str().unwrap().into(),
            ..host_validation.clone()
        };
        assert!(
            host.record_validation(&owner, "fixture-transfer", &wrong_commit)
                .is_err()
        );
        let id = host
            .record_validation(&owner, "fixture-transfer", &host_validation)
            .unwrap();
        assert_eq!(
            host.record_validation(&owner, "fixture-transfer", &host_validation)
                .unwrap(),
            id
        );
        let ReportState::Accepted(report) = wait.poll(&reopened).unwrap() else {
            panic!("the host transfer should unblock the existing report");
        };
        assert_eq!(
            report["data"]["_sandbox"]["artifacts"]["transfer_id"],
            "fixture-transfer"
        );
        assert_eq!(
            report["data"]["_sandbox"]["artifacts"]["repository_id"],
            json!(repository_id)
        );
        let sandbox = &report["data"]["_sandbox"];
        assert_eq!(sandbox["validation"], worker_evidence);
        assert_eq!(sandbox["host_validation"]["source"], "host_observed");
        let checks = sandbox["host_validation"]["checks"].as_array().unwrap();
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0]["commit"], host_validation.commit);
        assert_eq!(checks[0]["environment"], host_validation.environment);
        assert_eq!(checks[0]["summary"], host_validation.summary);
        assert_eq!(checks[0]["observer"], "owner");
        assert_eq!(checks[0]["observer_created_at"], 1.0);
        assert!(checks[0]["observed_at"].is_i64());
        assert!(
            event(&db, final_event)["_sandbox"]
                .get("host_validation")
                .is_none()
        );
        assert_eq!(cmd_events(&reopened, &wait_args, None), 0);
        host.retire_worker(access, binding).unwrap();
        let ReportState::Accepted(retained) = wait.poll(&reopened).unwrap() else {
            panic!("verified report must survive worker retirement");
        };
        assert_eq!(retained, report);
    }
}

#[test]
fn peer_request_and_final_keep_their_wire_identity_across_reserved_hops() {
    use crate::sandbox::{
        admission::Limits,
        protocol::{MAX_FINAL_FRAME, Outcome, validate_message_size},
        store::Delivery,
    };

    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1)",
            [],
        )
        .unwrap();
    let owner = HostIdentity::capture(
        &db,
        &crate::identity::resolve_from_name(&db, "owner").unwrap(),
    )
    .unwrap();
    let host = Store::initialize(&db).unwrap();
    let team = host.create_team(Some(&owner)).unwrap();
    let guest = |alias, file| {
        GuestNode::new(
            root.path(),
            file,
            &host,
            &team.id,
            Access::Host(&owner),
            alias,
            2.0,
        )
    };
    let requester = guest("requesterlongname", "alpha.db");
    let reporter = guest("bravo", "bravo.db");
    let a = &requester.worker.binding;
    let b = &reporter.worker.binding;
    requester.refresh_directory(&host, 2);
    let a_store = requester.store();
    let b_store = reporter.store();
    let now = now_epoch_i64();
    let host_declined = |route: &Binding, message: &Message| {
        db.conn().query_row(
            "SELECT accepted = 2 AND rejected = 1 FROM sandbox_outbox
             WHERE forwarded_sequence = ? AND forwarded_incarnation = ? AND route = ? AND digest = ?",
            params![message.id.sequence, message.id.origin.incarnation,
                serde_json::to_string(route).unwrap(), message.digest.as_slice()],
            |row| row.get::<_, bool>(0),
        ).unwrap()
    };
    let ask = || {
        run_cmd_send(
            &requester.db,
            "guest",
            &[
                "send",
                "--json",
                "--intent",
                "request",
                "--thread",
                "peer-work",
                "@bravo",
                "--",
                "test peer result",
            ],
        )
    };
    assert_eq!(ask(), 0);
    let refused = a_store.next_pending(a, now).unwrap().unwrap();
    assert!(refused.payload.expects_result);
    assert!(!refused.payload.assigned_result);
    let mut a_inbox = HostInbox::new(&db, &host, a);
    let mut b_inbox = HostInbox::new(&db, &host, b);
    let requester_run = serde_json::to_string(&(&a.sandbox, &a.worker.generation)).unwrap();
    db.conn()
        .execute(
            "INSERT INTO sandbox_usage VALUES ('run', ?, ?, 0)",
            params![requester_run, Limits::default().run.messages],
        )
        .unwrap();
    bridge_step(&host, &requester, 3, &mut a_inbox, false, false);
    assert_eq!(
        a_store.delivery(&refused.id, now).unwrap(),
        Some(Delivery::Rejected)
    );
    assert_eq!(db.get_last_event_id(), 0);
    assert!(host.next_pending(b, now).unwrap().is_none());
    assert_eq!(
        db.conn()
            .query_row("SELECT count(*) FROM sandbox_result_requests", [], |row| {
                row.get::<_, i64>(0)
            },)
            .unwrap(),
        0
    );
    db.conn()
        .execute(
            "DELETE FROM sandbox_usage WHERE scope = 'run' AND scope_key = ?",
            [requester_run],
        )
        .unwrap();
    assert_eq!(ask(), 0);
    let refused_at_guest = a_store.next_pending(a, now).unwrap().unwrap();
    bridge_step(&host, &requester, 4, &mut a_inbox, false, false);
    let reporter_run = serde_json::to_string(&(&b.sandbox, &b.worker.generation)).unwrap();
    reporter
        .db
        .conn()
        .execute(
            "INSERT INTO sandbox_usage VALUES ('run', ?, ?, 0)",
            params![reporter_run, Limits::default().run.messages],
        )
        .unwrap();
    bridge_step(&host, &reporter, 4, &mut b_inbox, false, true);
    assert!(host_declined(b, &refused_at_guest));
    assert_eq!(reporter.db.get_last_event_id(), 0);
    let mut after_decline = addressed(
        message(b.worker.clone(), 98, &a.worker.worker),
        &a.worker.generation,
    );
    after_decline.payload.result = Some(Outcome::Completed);
    after_decline.payload.intent = Intent::Inform;
    after_decline.payload.thread = refused_at_guest.payload.thread.clone();
    let after_decline = Message::new(
        after_decline.id,
        MessagePayload {
            reply_to: Some(refused_at_guest.id),
            ..after_decline.payload
        },
    )
    .unwrap();
    assert_eq!(
        host.import(Receiver::Host, b, &after_decline, now, |_| panic!(
            "declined assignment must not publish a final"
        ))
        .unwrap(),
        Import::Rejected,
    );
    reporter
        .db
        .conn()
        .execute("DELETE FROM sandbox_usage WHERE scope='run'", [])
        .unwrap();

    assert_eq!(ask(), 0);
    let request = a_store.next_pending(a, now).unwrap().unwrap();
    let requester_event = requester.db.get_last_event_id();
    bridge_step(&host, &requester, 5, &mut a_inbox, false, false);
    assert_eq!(host.next_pending(b, now).unwrap(), Some(request.clone()));
    bridge_step(&host, &reporter, 5, &mut b_inbox, true, true);
    let reporter_event = reporter.db.get_last_event_id();
    assert_eq!(
        event(&reporter.db, reporter_event)["_sandbox"]["id"],
        json!(request.id)
    );
    // Losing and replaying the assignment receipt keeps one local reservation.
    bridge_step(&host, &reporter, 6, &mut b_inbox, false, true);
    assert_eq!(reporter.db.get_last_event_id(), reporter_event);

    assert_eq!(ask(), 0);
    let missing_return = a_store.next_pending(a, now).unwrap().unwrap();
    let missing_requester_event = requester.db.get_last_event_id();
    bridge_step(&host, &requester, 6, &mut a_inbox, false, false);
    bridge_step(&host, &reporter, 7, &mut b_inbox, false, true);
    let missing_return_event = reporter.db.get_last_event_id().to_string();

    // The exact destination envelope is larger than the sender's envelope.
    let mut oversized = addressed(
        message(b.worker.clone(), 99, &a.worker.worker),
        &a.worker.generation,
    );
    oversized.payload.result = Some(Outcome::Completed);
    oversized.payload.intent = Intent::Inform;
    oversized.payload.thread = request.payload.thread.clone();
    oversized.payload.reply_to = Some(request.id.clone());
    let near_limit = (MAX_FINAL_FRAME - 1400..MAX_FINAL_FRAME)
        .step_by(4)
        .find_map(|bytes| {
            oversized.payload.text = "x".repeat(bytes);
            let candidate = Message::new(oversized.id.clone(), oversized.payload.clone()).unwrap();
            (validate_message_size(Receiver::Host, b, &candidate).is_ok()
                && validate_message_size(Receiver::Guest, a, &candidate).is_err())
            .then_some(candidate)
        })
        .expect("a final that fits only the shorter binding");
    assert_eq!(
        host.import(Receiver::Host, b, &near_limit, now, |tx| b_inbox
            .insert(tx, &near_limit))
            .unwrap(),
        Import::Rejected
    );

    for db in [&db, &requester.db, &reporter.db] {
        db.conn()
            .execute(
                "UPDATE sandbox_usage SET messages = ? WHERE scope = 'run'",
                [Limits::default().run.messages],
            )
            .unwrap();
    }
    let claim = json!({
        "commit": "a".repeat(40),
        "environment": "openshell.test",
        "summary": "cargo test passed",
    });
    assert_eq!(
        run_cmd_send(
            &reporter.db,
            "guest",
            &[
                "send",
                "--json",
                "@requesterlongname",
                "--result",
                "completed",
                "--reply-to",
                &reporter_event.to_string(),
                "--result-validation",
                &claim.to_string(),
                "--",
                "peer final at full usage",
            ]
        ),
        0
    );
    let final_report = b_store.next_pending(b, now).unwrap().unwrap();
    assert_eq!(final_report.payload.result, Some(Outcome::Completed));
    bridge_step(&host, &reporter, 8, &mut b_inbox, false, false);
    assert_eq!(
        b_store.delivery(&final_report.id, now).unwrap(),
        Some(Delivery::Accepted)
    );
    assert_eq!(
        host.next_pending(a, now).unwrap(),
        Some(final_report.clone())
    );
    bridge_step(&host, &requester, 7, &mut a_inbox, true, true);
    let final_event = requester.db.get_last_event_id();
    let received = event(&requester.db, final_event);
    assert_eq!(received["_sandbox"]["id"], json!(final_report.id));
    assert_eq!(received["_sandbox"]["result"], "completed");
    assert_eq!(
        received["_sandbox"]["validation"],
        json!({"source": "worker_reported", "claims": [claim]}),
    );
    assert_eq!(received["reply_to_local"], requester_event);
    bridge_step(&host, &requester, 8, &mut a_inbox, false, true);
    assert_eq!(requester.db.get_last_event_id(), final_event);

    requester
        .db
        .conn()
        .execute(
            "DELETE FROM sandbox_result_expected WHERE request = ?",
            [serde_json::to_string(&missing_return.id).unwrap()],
        )
        .unwrap();
    requester
        .db
        .conn()
        .execute("DELETE FROM events WHERE id = ?", [missing_requester_event])
        .unwrap();
    assert_eq!(
        run_cmd_send(
            &reporter.db,
            "guest",
            &[
                "send",
                "--json",
                "@requesterlongname",
                "--result",
                "failed",
                "--reply-to",
                &missing_return_event,
                "--",
                "accepted by host but unavailable at requester",
            ]
        ),
        0
    );
    let declined = b_store.next_pending(b, now).unwrap().unwrap();
    bridge_step(&host, &reporter, 9, &mut b_inbox, false, false);
    assert_eq!(
        b_store.delivery(&declined.id, now).unwrap(),
        Some(Delivery::Accepted)
    );
    bridge_step(&host, &requester, 9, &mut a_inbox, false, true);
    assert!(host_declined(a, &declined));
    assert_eq!(requester.db.get_last_event_id(), final_event);
    assert!(host.next_pending(a, now).unwrap().is_none());
    let settled: i64 = db
        .conn()
        .query_row(
            "SELECT count(*) FROM sandbox_result_requests WHERE final_event IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(settled, 2);
}

#[test]
fn assigned_final_reports_overtake_progress_and_spend_only_their_reservations() {
    use crate::sandbox::admission::Limits;
    use crate::sandbox::protocol::Outcome;
    use crate::sandbox::store::Delivery;

    let root = tempfile::tempdir().unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    host_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1)",
            [],
        )
        .unwrap();
    let sender = crate::identity::resolve_from_name(&host_db, "owner").unwrap();
    let owner = HostIdentity::capture(&host_db, &sender).unwrap();
    let host = Store::initialize(&host_db).unwrap();
    let team = host.create_team(Some(&owner)).unwrap();
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host,
        &team.id,
        Access::Host(&owner),
        "worker",
        2.0,
    );
    let binding = &guest.worker.binding;
    let guest_store = guest.store();
    let run_key = serde_json::to_string(&(&binding.sandbox, &binding.worker.generation)).unwrap();
    let target = format!("@{}", binding.worker.worker);
    let assign = |text| {
        run_cmd_send(
            &host_db,
            "owner",
            &[
                "send", "--json", "--intent", "request", "--thread", "work", &target, "--", text,
            ],
        )
    };
    let defaults = Limits::default();
    host_db
        .conn()
        .execute(
            "INSERT INTO sandbox_usage VALUES ('run', ?, ?, 0)",
            params![run_key, defaults.run.messages - 1],
        )
        .unwrap();
    assert_eq!(assign("without report room"), 1);
    assert_eq!(host_db.get_last_event_id(), 0);
    assert!(
        host.next_pending(binding, now_epoch_i64())
            .unwrap()
            .is_none()
    );
    host_db
        .conn()
        .execute("DELETE FROM sandbox_usage", [])
        .unwrap();

    // A retained request from a previous build carries sender routing
    // metadata but no host-authored assignment marker or reservation.
    let mut legacy = addressed(
        message(owner.origin(host.incarnation()), 1, &binding.worker.worker),
        &binding.worker.generation,
    )
    .payload;
    legacy.sender_routing_generation =
        Some(host_recipient_generation(host_db.conn(), "owner", 1.0).unwrap());
    let legacy = host
        .enqueue(
            Receiver::Guest,
            binding,
            owner.origin(host.incarnation()),
            legacy,
            now_epoch_i64(),
            super::super::stage_guest_message,
        )
        .unwrap();
    assert!(!legacy.payload.assigned_result);

    for text in ["one", "two", "three"] {
        assert_eq!(assign(text), 0);
    }
    bridge_step(
        &host,
        &guest,
        2,
        &mut HostInbox::new(&host_db, &host, binding),
        false,
        true,
    );
    let references: Vec<String> = guest.db.conn().prepare(
        "SELECT CAST(request_event AS TEXT) FROM sandbox_result_requests ORDER BY request_event"
    ).unwrap().query_map([], |row| row.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    assert_eq!(references.len(), 3);
    let send = |flags: &[&str], text| {
        let mut args = vec!["send", "--json", "@owner"];
        args.extend_from_slice(flags);
        args.extend(["--", text]);
        run_cmd_send(&guest.db, "guest", &args)
    };
    let first = references[0].as_str();
    assert_eq!(
        send(
            &["--result", "completed", "--reply-to", "1"],
            "legacy request"
        ),
        1
    );
    assert_eq!(send(&["--result", "completed"], "no request"), 1);
    assert_eq!(
        send(
            &[
                "--result",
                "completed",
                "--intent",
                "ack",
                "--reply-to",
                first
            ],
            "wrong intent"
        ),
        1
    );
    assert_eq!(
        send(
            &[
                "--result",
                "completed",
                "--thread",
                "wrong",
                "--reply-to",
                first
            ],
            "wrong thread"
        ),
        1
    );
    assert_eq!(send(&["--reply-to", first], "progress"), 0);
    bridge_step(
        &host,
        &guest,
        3,
        &mut HostInbox::new(&host_db, &host, binding),
        false,
        false,
    );
    let completed = || {
        host_db
            .conn()
            .query_row(
                "SELECT count(*) FROM sandbox_result_requests WHERE final_event IS NOT NULL",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert_eq!(completed(), 0);
    assert_eq!(send(&[], "blocked ordinary head"), 0);
    let now = now_epoch_i64();
    let ordinary = guest_store.next_pending(binding, now).unwrap().unwrap();

    assert_eq!(
        send(
            &["--result", "failed", "--reply-to", first],
            "rejected draft"
        ),
        0
    );
    let rejected = guest_store.next_pending(binding, now).unwrap().unwrap();
    guest_store
        .reject(binding, &rejected.id, &rejected.digest, now)
        .unwrap();
    let guest_usage = || {
        guest
            .db
            .conn()
            .query_row(
                "SELECT messages FROM sandbox_usage WHERE scope = 'run'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    let before_correction = guest_usage();
    let set_guest_usage = |count| {
        guest
            .db
            .conn()
            .execute(
                "UPDATE sandbox_usage SET messages = ? WHERE scope = 'run'",
                [count],
            )
            .unwrap()
    };
    set_guest_usage(defaults.run.messages);
    assert_eq!(
        send(
            &["--result", "completed", "--reply-to", first],
            "cannot archive draft"
        ),
        1
    );
    assert_eq!(guest_usage(), defaults.run.messages);
    set_guest_usage(before_correction);
    assert_eq!(
        send(
            &["--result", "completed", "--reply-to", first],
            "corrected final"
        ),
        0
    );
    assert_eq!(guest_usage(), before_correction + 1);
    assert_eq!(
        guest_store.delivery(&rejected.id, now).unwrap(),
        Some(Delivery::Rejected)
    );

    let saturate = |db: &HcomDb| {
        db.conn()
            .execute(
                "UPDATE sandbox_usage SET messages = ? WHERE scope = 'run'",
                [defaults.run.messages],
            )
            .unwrap();
    };
    saturate(&host_db);
    saturate(&guest.db);
    let mut tight = defaults;
    tight.pace.messages = 1;
    tight.pace_seconds = 3600;
    let host = Store::with_limits(&host_db, tight).unwrap();
    let mut host_inbox = HostInbox::new(&host_db, &host, binding);
    assert_eq!(send(&[], "ordinary quota still full"), 1);
    assert!(
        host.import(Receiver::Host, binding, &ordinary, now, |tx| host_inbox
            .insert(tx, &ordinary))
            .is_err()
    );
    let oversized = "x".repeat(64 * 1024);
    assert_eq!(
        send(&["--result", "completed", "--reply-to", first], &oversized),
        1
    );
    for (reference, outcome) in references.iter().skip(1).zip(["failed", "cancelled"]) {
        assert_eq!(
            send(
                &["--result", outcome, "--reply-to", reference],
                "final summary"
            ),
            0
        );
    }
    assert_eq!(
        send(
            &["--result", "failed", "--reply-to", first],
            "conflicting report"
        ),
        1
    );
    let first_final = guest_store.next_pending(binding, now).unwrap().unwrap();
    assert!(first_final.id.sequence > ordinary.id.sequence);
    assert_eq!(first_final.payload.result, Some(Outcome::Completed));
    bridge_step(&host, &guest, 4, &mut host_inbox, true, false);
    assert_eq!(completed(), 1);
    assert_eq!(
        guest_store.delivery(&first_final.id, now).unwrap(),
        Some(Delivery::Pending)
    );
    assert_eq!(
        guest_store
            .delivery(&first_final.id, now + defaults.queue_ttl_seconds + 1)
            .unwrap(),
        Some(Delivery::Pending)
    );
    assert_eq!(
        guest_store.delivery(&ordinary.id, now).unwrap(),
        Some(Delivery::Pending)
    );
    let mut conflict = first_final.payload.clone();
    conflict.result = Some(Outcome::Cancelled);
    let conflict = Message::new(
        MessageId {
            origin: binding.worker.clone(),
            sequence: 100,
        },
        conflict,
    )
    .unwrap();
    // Conflicting finals receive a rejection even with no pacing credit.
    assert_eq!(
        host.import(Receiver::Host, binding, &conflict, now, |_| panic!(
            "conflict reached the host inbox"
        ))
        .unwrap(),
        Import::Rejected,
    );

    guest
        .db
        .conn()
        .execute(
            "UPDATE sandbox_outbox SET expires_at = ? WHERE sequence = ?",
            params![now - 1, ordinary.id.sequence],
        )
        .unwrap();
    bridge_step(&host, &guest, 5, &mut host_inbox, false, false);
    assert_eq!(completed(), 3);
    assert_eq!(
        guest_store.delivery(&first_final.id, now).unwrap(),
        Some(Delivery::Accepted)
    );
    let finalized: Vec<String> = host_db
        .conn()
        .prepare(
            "SELECT json_extract(e.data, '$._sandbox.result')
         FROM sandbox_result_requests r JOIN events e ON e.id = r.final_event
         ORDER BY r.request_event",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(finalized, ["completed", "failed", "cancelled"]);
    for db in [&host_db, &guest.db] {
        let charged: i64 = db
            .conn()
            .query_row(
                "SELECT messages FROM sandbox_usage WHERE scope = 'run'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(charged, defaults.run.messages);
    }
}

#[test]
fn accepted_guest_delivery_requires_hook_evidence_and_survives_disconnect() {
    use super::super::peer::Peer;
    use crate::sandbox::receipts::view;

    let root = tempfile::tempdir().unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    host_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1)",
            [],
        )
        .unwrap();
    let sender = crate::identity::resolve_from_name(&host_db, "owner").unwrap();
    let owner = HostIdentity::capture(&host_db, &sender).unwrap();
    let host_store = Store::initialize(&host_db).unwrap();
    let team = host_store.create_team(Some(&owner)).unwrap();
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host_store,
        &team.id,
        Access::Host(&owner),
        "worker",
        2.0,
    );
    let binding = &guest.worker.binding;
    let target = format!("@{}", binding.worker.worker);
    assert_eq!(
        run_cmd_send(
            &host_db,
            "owner",
            &["send", "--json", &target, "--", "test receipt"]
        ),
        0
    );
    let event_id = host_db.get_last_event_id();
    let read = || view(host_db.conn(), event_id).unwrap();
    assert_eq!(read()["routes"][0]["transport"], "pending");

    let guest_store = guest.store();
    let mut host_inbox = HostInbox::new(&host_db, &host_store, binding);
    let mut guest_inbox = guest.inbox();
    let peers = |epoch| {
        (
            Peer::new(
                &host_store,
                binding,
                epoch,
                Receiver::Host,
                None,
                Default::default(),
                host_store.snapshot_directory(binding).unwrap(),
            )
            .unwrap(),
            Peer::new(
                &guest_store,
                binding,
                epoch,
                Receiver::Guest,
                None,
                Default::default(),
                None,
            )
            .unwrap(),
        )
    };
    let (mut host, mut peer) = peers(2);
    deliver_all(&mut host, &mut peer, &mut guest_inbox);
    deliver_all(&mut peer, &mut host, &mut host_inbox);
    assert!(host.poll_outbox().unwrap());
    deliver_all(&mut host, &mut peer, &mut guest_inbox);
    deliver_all(&mut peer, &mut host, &mut host_inbox);
    let prepared = crate::hooks::common::prepare_pending_messages(&guest.db, "guest").unwrap();
    guest
        .db
        .advance_instance_cursor("guest", prepared.ack.last_event_id)
        .unwrap();
    guest
        .db
        .conn()
        .execute(
            "UPDATE instances SET status = 'listening' WHERE name = 'guest'",
            [],
        )
        .unwrap();

    assert!(host.observe_now().unwrap());
    deliver_all(&mut host, &mut peer, &mut guest_inbox);
    deliver_all(&mut peer, &mut host, &mut host_inbox);
    let pending = read();
    assert_eq!(pending["routes"][0]["transport"], "accepted");
    assert_eq!(pending["routes"][0]["agent_delivery"], "unknown");
    assert_eq!(pending["routes"][0]["bridge"]["connection"], "connected");
    assert_eq!(pending["routes"][0]["bridge"]["last_activity"], "listening");
    drop(host);
    drop(peer);
    assert_eq!(read()["routes"][0]["bridge"]["connection"], "disconnected");
    assert_eq!(read()["routes"][0]["bridge"]["last_activity"], "listening");

    crate::hooks::common::commit_delivery_ack(&guest.db, &prepared.ack);
    assert_eq!(read()["routes"][0]["agent_delivery"], "unknown");
    let (mut host, mut peer) = peers(3);
    deliver_all(&mut host, &mut peer, &mut guest_inbox);
    deliver_all(&mut peer, &mut host, &mut host_inbox);
    assert!(host.observe_now().unwrap());
    deliver_all(&mut host, &mut peer, &mut guest_inbox);
    deliver_all(&mut peer, &mut host, &mut host_inbox);
    let delivered = read();
    assert_eq!(delivered["id"], pending["id"]);
    assert_eq!(delivered["routes"][0]["transport"], "accepted");
    assert_eq!(delivered["routes"][0]["agent_delivery"], "observed");
    assert_eq!(delivered["routes"][0]["bridge"]["last_activity"], "active");
    assert_eq!(delivered["routes"][0]["bridge"]["epoch"], 3);
    host.begin_drain(true).unwrap();
    host.complete_rotation();
    drop(host);
    assert_eq!(read()["routes"][0]["agent_delivery"], "observed");
    assert_eq!(read()["routes"][0]["bridge"]["connection"], "rotating");
    drop(peer);
    let (mut host, mut peer) = peers(4);
    deliver_all(&mut host, &mut peer, &mut guest_inbox);
    deliver_all(&mut peer, &mut host, &mut host_inbox);
    assert!(host.observe_now().unwrap());
    deliver_all(&mut host, &mut peer, &mut guest_inbox);
    deliver_all(&mut peer, &mut host, &mut host_inbox);
    assert_eq!(read()["routes"][0]["bridge"]["connection"], "connected");
    drop(host);
    assert_eq!(read()["routes"][0]["bridge"]["connection"], "disconnected");
}

#[test]
fn guest_broadcast_routes_to_bound_team_with_stable_ids_and_postcommit_wakes() {
    let root = tempfile::tempdir().unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    host_db
        .conn()
        .execute_batch(
            "INSERT INTO instances (name, created_at) VALUES
             ('host_a', 1), ('host_b', 2), ('outsider_host', 3), ('other_team_host', 4);
             INSERT INTO instances (name, created_at, status) VALUES ('stopped_host', 5, 'stopped');",
        )
        .unwrap();
    let host_store = Store::initialize(&host_db).unwrap();
    let cap = |name| {
        HostIdentity::capture(
            &host_db,
            &crate::identity::resolve_from_name(&host_db, name).unwrap(),
        )
        .unwrap()
    };
    let (owner, host_a, stopped_host, other_owner) = (
        cap("host_b"),
        cap("host_a"),
        cap("stopped_host"),
        cap("other_team_host"),
    );
    let team = host_store.create_team(Some(&owner)).unwrap();
    host_store
        .enroll_host(&team.id, Access::Host(&owner), &host_a)
        .unwrap();
    host_store
        .enroll_host(&team.id, Access::Host(&owner), &stopped_host)
        .unwrap();
    let other_team = host_store.create_team(Some(&other_owner)).unwrap();

    let guest_a = GuestNode::new(
        root.path(),
        "ga.db",
        &host_store,
        &team.id,
        Access::Host(&owner),
        "alpha",
        10.0,
    );
    let guest_b = GuestNode::new(
        root.path(),
        "gb.db",
        &host_store,
        &team.id,
        Access::Host(&owner),
        "bravo",
        20.0,
    );
    guest_b
        .db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at, last_event_id) VALUES ('unrelated', 21, 0)",
            [],
        )
        .unwrap();
    let guest_c = GuestNode::new(
        root.path(),
        "gc.db",
        &host_store,
        &team.id,
        Access::Host(&owner),
        "charlie",
        30.0,
    );
    guest_a.refresh_directory(&host_store, 2);
    guest_b.refresh_directory(&host_store, 2);
    guest_c.refresh_directory(&host_store, 2);
    let retired = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&owner),
            "retired",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "vm-retired",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap();
    host_store
        .retire_worker(Access::Host(&owner), &retired.binding)
        .unwrap();
    let outside = host_store
        .reserve_worker(
            &other_team.id,
            Access::Host(&other_owner),
            "outsider",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "vm-out",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap();

    let host_a_wake = wake_listener(&host_db, "host_a", "pty");
    let host_b_wake = wake_listener(&host_db, "host_b", "pty");
    let host_b_inject = wake_listener(&host_db, "host_b", "inject");
    let outsider_wake = wake_listener(&host_db, "outsider_host", "pty");
    let stopped_wake = wake_listener(&host_db, "stopped_host", "pty");
    let observer_wake = wake_listener(&host_db, "host_a", "events_stream");
    let guest_b_wake = wake_listener(&guest_b.db, "guest", "pty");
    let guest_c_wake = wake_listener(&guest_c.db, "guest", "pty");

    // Enqueue broadcast 1 via guest_send API and verify escaping feedback, then broadcast 2
    // and direct message 3 via ordinary `hcom send` CLI.
    let ga_id = crate::identity::resolve_from_name(&guest_a.db, "guest").unwrap();
    let target =
        crate::sandbox::guest_send::resolve(&guest_a.db, &ga_id, Some(&[]), true, None, false)
            .unwrap()
            .unwrap();
    let queued = crate::sandbox::guest_send::queue(
        &guest_a.db,
        &ga_id,
        &target,
        "team update\r\nline2\t@outsider_host",
        &crate::messages::MessageEnvelope {
            intent: Some(crate::messages::MessageIntent::Request),
            ..Default::default()
        },
        None,
        None,
    )
    .unwrap();
    assert!(queued.broadcast && queued.queued_to.is_empty());
    assert!(queued.escaped_controls);
    assert_eq!(queued.display_target, "team broadcast");
    assert_eq!(queued.forwarding, "pending");
    let journal = event(&guest_a.db, queued.event_id);
    assert_eq!(journal["queued_to"], json!([]));
    assert_eq!(journal["_sandbox"]["broadcast"], json!(true));
    assert_eq!(
        journal["text"],
        json!("team update\\u000d\nline2\t@outsider_host")
    );
    assert_eq!(
        run_cmd_send(
            &guest_a.db,
            "guest",
            &["send", "--json", "--broadcast", "--", "second broadcast"]
        ),
        0
    );
    assert_eq!(
        run_cmd_send(
            &guest_a.db,
            "guest",
            &["send", "--json", "@bravo", "--", "direct followup"]
        ),
        0
    );

    let now = now_epoch_i64();
    let wire_b1 = guest_a
        .store()
        .next_pending(&guest_a.worker.binding, now)
        .unwrap()
        .unwrap();
    let mut host_inbox_a = HostInbox::new(&host_db, &host_store, &guest_a.worker.binding);

    // Start after the directory refresh at epoch 2. Drop the first receipt to exercise replay.
    bridge_step(&host_store, &guest_a, 3, &mut host_inbox_a, true, false);
    host_a_wake.accept().expect("host_a wakes");
    host_b_wake.accept().expect("host_b wakes via wake_ports");
    observer_wake.accept().expect("observer wakes");
    for sock in [&host_b_inject, &outsider_wake, &stopped_wake] {
        assert_eq!(
            sock.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    let host_event_id = host_db.get_last_event_id();
    let host_ev = event(&host_db, host_event_id);
    assert_eq!(host_ev["mentions"], json!(["host_a", "host_b"]));
    assert_eq!(host_ev["delivered_to"], json!(["host_a", "host_b"]));
    assert_eq!(
        host_ev["queued_to"],
        json!([
            guest_b.worker.binding.worker.worker,
            guest_c.worker.binding.worker.worker
        ])
    );
    assert_eq!(host_ev["_sandbox"]["id"], json!(wire_b1.id));
    assert_eq!(
        host_ev["_sandbox"]["recipient_created_ats"],
        json!({"host_a": 1.0, "host_b": 2.0})
    );
    assert_eq!(host_db.get_unread_messages("host_a").len(), 1);
    assert_eq!(host_db.get_unread_messages("host_b").len(), 1);
    for excluded in ["outsider_host", "other_team_host", "stopped_host"] {
        assert!(host_db.get_unread_messages(excluded).is_empty());
    }
    assert!(
        crate::relay::push::build_push_payload(&host_db, "device")
            .unwrap()
            .1
            .is_empty()
    );
    for none_route in [&guest_a.worker.binding, &retired.binding, &outside.binding] {
        assert!(host_store.next_pending(none_route, now).unwrap().is_none());
    }

    // Reconnect and replay the first broadcast before draining the other two messages.
    bridge_step(&host_store, &guest_a, 4, &mut host_inbox_a, false, false);
    assert_eq!(
        host_db
            .conn()
            .query_row(
                "SELECT count(*) FROM events WHERE type='message'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        3
    );
    for socket in [&host_a_wake, &host_b_wake] {
        socket
            .accept()
            .expect("the second broadcast wakes each host");
        assert_eq!(
            socket.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    // Deliver to guest_b: drop after first to verify guest replay, then drain remaining in FIFO order.
    let mut host_inbox_b = HostInbox::new(&host_db, &host_store, &guest_b.worker.binding);
    bridge_step(&host_store, &guest_b, 3, &mut host_inbox_b, true, true);
    guest_b_wake.accept().expect("guest_b wakes");
    let guest_b_first = guest_b.db.get_last_event_id();
    bridge_step(&host_store, &guest_b, 4, &mut host_inbox_b, false, true);
    let gb_msgs: Vec<String> = guest_b
        .db
        .get_unread_messages("guest")
        .into_iter()
        .map(|m| m.text)
        .collect();
    assert_eq!(
        gb_msgs,
        [
            "team update\\u000d\nline2\t@outsider_host",
            "second broadcast",
            "direct followup"
        ]
    );
    assert!(guest_b.db.get_unread_messages("unrelated").is_empty());

    // guest_c queue remained intact until delivered independently.
    assert_eq!(
        host_store
            .next_pending(&guest_c.worker.binding, now)
            .unwrap(),
        Some(wire_b1.clone())
    );
    let mut host_inbox_c = HostInbox::new(&host_db, &host_store, &guest_c.worker.binding);
    bridge_step(&host_store, &guest_c, 3, &mut host_inbox_c, false, true);
    guest_c_wake.accept().expect("guest_c wakes");
    assert_eq!(guest_c.db.get_unread_messages("guest").len(), 2);

    // Directed replies to received broadcast correlate for guest_b and host_a, reject outsider/replaced host.
    assert_eq!(
        run_cmd_send(
            &guest_b.db,
            "guest",
            &[
                "send",
                "--json",
                "--intent",
                "ack",
                "--reply-to",
                &guest_b_first.to_string(),
                "@alpha",
                "--",
                "ack broadcast"
            ]
        ),
        0
    );
    let gb_reply = guest_b
        .store()
        .next_pending(&guest_b.worker.binding, now)
        .unwrap()
        .unwrap();
    let Imported::New(host_reply_ev) = apply(
        &host_store,
        Receiver::Host,
        &guest_b.worker.binding,
        &gb_reply,
        &mut host_inbox_b,
    ) else {
        panic!("expected forwarded guest reply");
    };
    assert_eq!(
        event(&host_db, host_reply_ev)["reply_to_local"],
        json!(host_event_id)
    );
    let mut guest_a_inbox = guest_a.inbox();
    let fwd_reply = host_store
        .next_pending(&guest_a.worker.binding, now)
        .unwrap()
        .unwrap();
    let Imported::New(ga_reply_ev) = apply(
        &guest_a.store(),
        Receiver::Guest,
        &guest_a.worker.binding,
        &fwd_reply,
        &mut guest_a_inbox,
    ) else {
        panic!("expected guest_a reply");
    };
    assert_eq!(
        event(&guest_a.db, ga_reply_ev)["reply_to_local"],
        json!(queued.event_id)
    );

    let host_a_id = crate::identity::resolve_from_name(&host_db, "host_a").unwrap();
    let host_reply = crate::sandbox::outgoing::queue(
        &host_db,
        &host_a_id,
        &guest_a.worker,
        "host ack",
        &crate::messages::MessageEnvelope {
            intent: Some(crate::messages::MessageIntent::Ack),
            ..Default::default()
        },
        Some(host_event_id),
    )
    .unwrap();
    assert_eq!(
        event(&host_db, host_reply.event_id)["reply_to_local"],
        json!(host_event_id)
    );
    let outsider_id = crate::identity::resolve_from_name(&host_db, "outsider_host").unwrap();
    assert!(
        crate::sandbox::outgoing::queue(
            &host_db,
            &outsider_id,
            &guest_a.worker,
            "outsider",
            &Default::default(),
            Some(host_event_id)
        )
        .is_err()
    );
    host_db
        .conn()
        .execute(
            "UPDATE instances SET created_at = 99 WHERE name = 'host_a'",
            [],
        )
        .unwrap();
    let replaced_a = crate::identity::resolve_from_name(&host_db, "host_a").unwrap();
    host_store
        .enroll_host(
            &team.id,
            Access::Host(&owner),
            &HostIdentity::capture(&host_db, &replaced_a).unwrap(),
        )
        .unwrap();
    assert!(
        crate::sandbox::outgoing::queue(
            &host_db,
            &replaced_a,
            &guest_a.worker,
            "stale",
            &Default::default(),
            Some(host_event_id)
        )
        .is_err()
    );

    // Host global `hcom send --broadcast` still reaches local hosts and omits sandboxes.
    assert_eq!(
        run_cmd_send(
            &host_db,
            "host_b",
            &["send", "--json", "--broadcast", "--", "global"]
        ),
        0
    );
    let global = event(&host_db, host_db.get_last_event_id());
    assert_eq!(global["scope"], json!("broadcast"));
    let delivered = global["delivered_to"].as_array().unwrap();
    assert!(delivered.contains(&json!("outsider_host")));
    assert!(!delivered.contains(&json!(guest_a.worker.binding.worker.worker)));
}

#[test]
fn guest_only_broadcast_forwards_without_waking_host_observers() {
    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('observer', 1)",
            [],
        )
        .unwrap();
    let observer = wake_listener(&db, "observer", "events_stream");
    let store = Store::initialize(&db).unwrap();
    let team = store.create_team(None).unwrap();
    let access = Access::Controller(team.external_controller.as_ref().unwrap());
    let sender = GuestNode::new(root.path(), "a.db", &store, &team.id, access, "alpha", 2.0);
    let peer = GuestNode::new(root.path(), "b.db", &store, &team.id, access, "bravo", 3.0);
    let binding = &sender.worker.binding;
    let message = broadcast_msg(binding.worker.clone(), 1, "guest-only broadcast");
    let mut inbox = HostInbox::new(&db, &store, binding);
    let Imported::New(event_id) = apply(&store, Receiver::Host, binding, &message, &mut inbox)
    else {
        panic!("expected a new forwarding journal event");
    };
    assert_eq!(event(&db, event_id)["delivered_to"], json!([]));
    assert_eq!(
        store
            .next_pending(&peer.worker.binding, now_epoch_i64())
            .unwrap(),
        Some(message)
    );
    assert_eq!(
        observer.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn guest_broadcast_rejects_mixed_scopes_forgery_and_handles_oversized_team() {
    let root = tempfile::tempdir().unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    host_db
        .conn()
        .execute_batch(
            "INSERT INTO instances (name, created_at) VALUES ('host', 1), ('outsider', 2);",
        )
        .unwrap();
    let host_store = Store::initialize(&host_db).unwrap();
    let host_id = crate::identity::resolve_from_name(&host_db, "host").unwrap();
    let owner = HostIdentity::capture(&host_db, &host_id).unwrap();
    let team = host_store.create_team(Some(&owner)).unwrap();

    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host_store,
        &team.id,
        Access::Host(&owner),
        "alpha",
        10.0,
    );
    let sibling = GuestNode::new(
        root.path(),
        "sibling.db",
        &host_store,
        &team.id,
        Access::Host(&owner),
        "bravo",
        20.0,
    );

    // Seed direct + threaded events on guest.db to test reply-to mixed-scope rejection.
    crate::sandbox::outgoing::queue(
        &host_db,
        &host_id,
        &guest.worker,
        "direct",
        &crate::messages::MessageEnvelope {
            intent: Some(crate::messages::MessageIntent::Request),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    crate::sandbox::outgoing::queue(
        &host_db,
        &host_id,
        &guest.worker,
        "threaded",
        &crate::messages::MessageEnvelope {
            intent: Some(crate::messages::MessageIntent::Request),
            thread: Some("ops".into()),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let now = now_epoch_i64();
    let mut guest_inbox = guest.inbox();
    let w1 = host_store
        .next_pending(&guest.worker.binding, now)
        .unwrap()
        .unwrap();
    host_store
        .acknowledge(&guest.worker.binding, &w1.id, &w1.digest, now)
        .unwrap();
    let w2 = host_store
        .next_pending(&guest.worker.binding, now)
        .unwrap()
        .unwrap();
    let Imported::New(d_ev) = apply(
        &guest.store(),
        Receiver::Guest,
        &guest.worker.binding,
        &w1,
        &mut guest_inbox,
    ) else {
        panic!("direct event")
    };
    let Imported::New(t_ev) = apply(
        &guest.store(),
        Receiver::Guest,
        &guest.worker.binding,
        &w2,
        &mut guest_inbox,
    ) else {
        panic!("threaded event")
    };

    let before_guest = guest.db.get_last_event_id();
    let (d_ref, t_ref) = (d_ev.to_string(), t_ev.to_string());
    for bad in [
        vec!["send", "--json", "--broadcast", "@host", "--", "mixed"],
        vec![
            "send",
            "--json",
            "--broadcast",
            "--thread",
            "ops",
            "--",
            "mixed",
        ],
        vec![
            "send",
            "--json",
            "--broadcast",
            "--reply-to",
            &d_ref,
            "--",
            "mixed",
        ],
        vec![
            "send",
            "--json",
            "--broadcast",
            "--reply-to",
            &t_ref,
            "--",
            "mixed",
        ],
        vec![
            "send",
            "--json",
            "--broadcast",
            "--intent",
            "ack",
            "--reply-to",
            &d_ref,
            "--",
            "mixed",
        ],
        vec![
            "send",
            "--json",
            "--broadcast",
            "--title",
            "b",
            "--description",
            "d",
            "--",
            "bundle",
        ],
        vec!["send", "--json", "--", "implicit"],
        vec![
            "send",
            "--json",
            "--from",
            "bigboss",
            "--broadcast",
            "--",
            "spoof",
        ],
        vec!["send", "--json", "-b", "--broadcast", "--", "spoof"],
    ] {
        assert_eq!(
            run_cmd_send(&guest.db, "guest", &bad),
            1,
            "expected failure for {bad:?}"
        );
    }
    {
        use clap::Parser;
        let spoof_ctx = crate::shared::CommandContext {
            explicit_name: Some("other".into()),
            identity: Some(crate::shared::SenderIdentity {
                kind: crate::shared::SenderKind::Instance,
                name: "other".into(),
                instance_data: Some(json!({"created_at": 10.0})),
                session_id: None,
            }),
            go: true,
            identity_warning: None,
        };
        let mut spoof_args = crate::commands::send::SendArgs::try_parse_from([
            "send",
            "--json",
            "--broadcast",
            "--",
            "spoof",
        ])
        .unwrap();
        spoof_args.had_separator = true;
        assert_eq!(
            crate::commands::send::cmd_send(&guest.db, &spoof_args, Some(&spoof_ctx)),
            1
        );
    }
    assert_eq!(guest.db.get_last_event_id(), before_guest);
    assert!(
        guest
            .store()
            .next_pending(&guest.worker.binding, now)
            .unwrap()
            .is_none()
    );

    // HostInbox & GuestInbox forgery and retired-sender rejection.
    let mut host_inbox = HostInbox::new(&host_db, &host_store, &guest.worker.binding);
    let host_before = host_db.get_last_event_id();
    let mut forged_gen = broadcast_msg(guest.worker.binding.worker.clone(), 1, "gen");
    forged_gen.payload.sender_routing_generation = Some("fake".into());
    let forged_gen = Message::new(forged_gen.id, forged_gen.payload).unwrap();
    for bad_msg in [
        broadcast_msg(sibling.worker.binding.worker.clone(), 1, "forged origin"),
        forged_gen,
    ] {
        assert!(
            host_store
                .import(Receiver::Host, &guest.worker.binding, &bad_msg, now, |tx| {
                    host_inbox.insert(tx, &bad_msg)
                })
                .is_err()
        );
    }
    let self_msg = broadcast_msg(guest.worker.binding.worker.clone(), 3, "loopback");
    assert!(
        guest
            .store()
            .import(
                Receiver::Guest,
                &guest.worker.binding,
                &self_msg,
                now,
                |tx| guest_inbox.insert(tx, &self_msg)
            )
            .is_err()
    );

    // Legacy oversized team (>257 members) rejects broadcasts terminally without breaking directed traffic.
    host_db
        .conn()
        .execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 258)
             INSERT INTO instances(name, created_at) SELECT 'legacy_' || i, 50 FROM n;",
        )
        .unwrap();
    host_db
        .conn()
        .execute(
            "INSERT INTO sandbox_team_hosts SELECT ?, name, created_at FROM instances WHERE created_at = 50",
            [&team.id],
        )
        .unwrap();
    assert!(
        host_store
            .snapshot_directory(&guest.worker.binding)
            .unwrap()
            .is_none()
    );
    guest
        .store()
        .attach_bridge(&guest.worker.binding, 2)
        .unwrap()
        .write(|tx| guest_inbox.replace_directory(tx, None))
        .unwrap();
    assert_eq!(
        run_cmd_send(
            &guest.db,
            "guest",
            &["send", "--json", "--broadcast", "--", "oversized team"]
        ),
        0
    );
    let mut host_inbox = HostInbox::new(&host_db, &host_store, &guest.worker.binding);
    bridge_step(&host_store, &guest, 3, &mut host_inbox, false, false);
    assert!(
        guest
            .store()
            .next_pending(&guest.worker.binding, now)
            .unwrap()
            .is_none()
    );
    assert_eq!(host_db.get_last_event_id(), host_before);
    assert!(
        host_store
            .next_pending(&sibling.worker.binding, now)
            .unwrap()
            .is_none()
    );
    let oversized_msg_id: MessageId = serde_json::from_value(
        event(&guest.db, guest.db.get_last_event_id())["_sandbox"]["id"].clone(),
    )
    .unwrap();
    assert_eq!(
        guest.store().delivery(&oversized_msg_id, now).unwrap(),
        Some(crate::sandbox::store::Delivery::Rejected)
    );
    let direct_msg = addressed(
        message(
            guest.worker.binding.worker.clone(),
            2,
            &sibling.worker.binding.worker.worker,
        ),
        &sibling.worker.binding.worker.generation,
    );
    assert!(matches!(
        apply(
            &host_store,
            Receiver::Host,
            &guest.worker.binding,
            &direct_msg,
            &mut host_inbox
        ),
        Imported::New(_)
    ));
    let directed_ev = host_db.get_last_event_id();
    assert_eq!(
        host_store
            .next_pending(&sibling.worker.binding, now)
            .unwrap(),
        Some(direct_msg)
    );

    // Retired sender & stale guest instance rejected.
    host_store
        .retire_worker(Access::Host(&owner), &guest.worker.binding)
        .unwrap();
    let retired_msg = broadcast_msg(guest.worker.binding.worker.clone(), 4, "retired");
    assert!(
        host_store
            .import(
                Receiver::Host,
                &guest.worker.binding,
                &retired_msg,
                now,
                |tx| host_inbox.insert(tx, &retired_msg)
            )
            .is_err()
    );
    assert_eq!(host_db.get_last_event_id(), directed_ev);
    assert_ne!(host_before, directed_ev);

    guest
        .db
        .conn()
        .execute(
            "UPDATE instances SET created_at = 99 WHERE name = 'guest'",
            [],
        )
        .unwrap();
    assert_eq!(
        run_cmd_send(
            &guest.db,
            "guest",
            &["send", "--json", "--broadcast", "--", "stale"]
        ),
        1
    );
}

#[test]
fn guest_broadcast_rolls_back_events_all_queues_and_wakes_on_failure() {
    use crate::sandbox::admission::{Budget, Limits};

    let root = tempfile::tempdir().unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    host_db
        .conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('host', 1)",
            [],
        )
        .unwrap();
    let host_id = crate::identity::resolve_from_name(&host_db, "host").unwrap();
    let owner = HostIdentity::capture(&host_db, &host_id).unwrap();

    // Pending budget = 1 lets sibling_b forward_in pass and fails on sibling_c -> rolls back all writes.
    let tight = Store::with_limits(
        &host_db,
        Limits {
            pending: Budget {
                messages: 1,
                bytes: 1024 * 1024,
            },
            ..Limits::default()
        },
    )
    .unwrap();
    let team = tight.create_team(Some(&owner)).unwrap();
    let reserve = |alias| {
        tight
            .reserve_worker(
                &team.id,
                Access::Host(&owner),
                alias,
                Tool::Claude,
                Placement {
                    gateway: "gateway",
                    workspace: "default",
                    sandbox: alias,
                    incarnation: &uuid::Uuid::new_v4().to_string(),
                },
            )
            .unwrap()
            .binding
    };
    let (sender, sibling_b, sibling_c) = (reserve("alpha"), reserve("bravo"), reserve("charlie"));
    let host_wake = wake_listener(&host_db, "host", "pty");
    let observer_wake = wake_listener(&host_db, "host", "events_stream");
    let msg = broadcast_msg(sender.worker.clone(), 1, "atomic rollback");
    let now = now_epoch_i64();

    {
        let mut inbox = HostInbox::new(&host_db, &tight, &sender);
        assert!(
            tight
                .import(Receiver::Host, &sender, &msg, now, |tx| inbox
                    .insert(tx, &msg))
                .is_err()
        );
    }
    assert_eq!(host_db.get_last_event_id(), 0);
    assert!(tight.next_pending(&sibling_b, now).unwrap().is_none());
    assert!(tight.next_pending(&sibling_c, now).unwrap().is_none());
    assert_eq!(
        host_db
            .conn()
            .query_row("SELECT count(*) FROM sandbox_usage", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    for sock in [&host_wake, &observer_wake] {
        assert_eq!(
            sock.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    // Trigger failure on sandbox_inbox after events + both outboxes wrote also rolls back completely.
    let normal = Store::initialize(&host_db).unwrap();
    host_db
        .conn()
        .execute_batch(
            "CREATE TEMP TRIGGER abort_broadcast_inbox BEFORE INSERT ON sandbox_inbox
             BEGIN SELECT RAISE(ABORT, 'injected broadcast inbox failure'); END;",
        )
        .unwrap();
    let mut inbox = HostInbox::new(&host_db, &normal, &sender);
    assert!(
        normal
            .import(Receiver::Host, &sender, &msg, now, |tx| inbox
                .insert(tx, &msg))
            .is_err()
    );
    assert_eq!(host_db.get_last_event_id(), 0);
    assert!(normal.next_pending(&sibling_b, now).unwrap().is_none());
    assert!(normal.next_pending(&sibling_c, now).unwrap().is_none());
    for sock in [&host_wake, &observer_wake] {
        assert_eq!(
            sock.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    host_db
        .conn()
        .execute_batch("DROP TRIGGER abort_broadcast_inbox")
        .unwrap();

    let Imported::New(event_id) = apply(&normal, Receiver::Host, &sender, &msg, &mut inbox) else {
        panic!("expected retry success");
    };
    assert_eq!(event(&host_db, event_id)["delivered_to"], json!(["host"]));
    assert_eq!(
        normal.next_pending(&sibling_b, now).unwrap(),
        Some(msg.clone())
    );
    assert_eq!(normal.next_pending(&sibling_c, now).unwrap(), Some(msg));
    host_wake.accept().expect("host wakes after commit");
    observer_wake.accept().expect("observer wakes after commit");
}

/// Granted host deliveries retain verifiable membership evidence bound to the
/// route and worker generation; conflicting grants fail closed and ungranted
/// traffic retains nothing.
#[test]
fn guest_retains_grant_evidence_and_rejects_conflicting_ids() {
    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("guest.db")).unwrap();
    db.conn()
        .execute_batch("INSERT INTO instances (name, created_at) VALUES ('guest', 1);")
        .unwrap();
    let store = Store::initialize(&db).unwrap();
    let binding = Binding {
        team: "team".into(),
        sandbox: "sandbox".into(),
        worker: Origin {
            worker: "guest.realm".into(),
            generation: "one".into(),
            incarnation: store.incarnation().into(),
        },
    };
    let sender = Origin {
        worker: "host".into(),
        generation: "host-generation".into(),
        incarnation: uuid::Uuid::new_v4().to_string(),
    };
    let local = LocalWorker {
        name: "guest".into(),
        created_at: 1.0,
    };
    let mut inbox = GuestInbox::new(&db, &binding, &local).unwrap();
    let scoped = |sequence: i64, conversation: &str| {
        Message::new(
            MessageId {
                origin: sender.clone(),
                sequence,
            },
            MessagePayload {
                assigned_result: false,
                expects_result: false,
                validation: Vec::new(),
                artifact: None,
                result: None,
                target: binding.worker.worker.clone(),
                target_generation: Some(binding.worker.generation.clone()),
                sender_routing_generation: Some("host-recipient".into()),
                broadcast: false,
                thread: Some("work".into()),
                reply_to: None,
                conversation: Some(conversation.into()),
                intent: Intent::Inform,
                text: "scoped".into(),
            },
        )
        .unwrap()
    };
    let ungranted = Message::new(
        MessageId {
            origin: sender.clone(),
            sequence: 4,
        },
        MessagePayload {
            assigned_result: false,
            expects_result: false,
            validation: Vec::new(),
            artifact: None,
            result: None,
            target: binding.worker.worker.clone(),
            target_generation: Some(binding.worker.generation.clone()),
            sender_routing_generation: Some("host-recipient".into()),
            broadcast: false,
            thread: Some("work".into()),
            reply_to: None,
            conversation: None,
            intent: Intent::Inform,
            text: "plain".into(),
        },
    )
    .unwrap();
    let evidence_rows = || -> i64 {
        db.conn()
            .query_row(
                "SELECT count(*) FROM sandbox_guest_conversations",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };

    // A granted delivery retains exact evidence and stamps the local event.
    let Imported::New(granted_event) = apply(
        &store,
        Receiver::Guest,
        &binding,
        &scoped(1, "conv-1"),
        &mut inbox,
    ) else {
        panic!("expected granted import")
    };
    assert_eq!(
        event(&db, granted_event)["_sandbox"]["conversation"],
        json!("conv-1")
    );
    let (label, generation, retained): (String, String, String) = db
        .conn()
        .query_row(
            "SELECT label, generation, binding FROM sandbox_guest_conversations
             WHERE conversation = 'conv-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(label, "work");
    assert_eq!(generation, "one");
    assert_eq!(retained, serde_json::to_string(&binding).unwrap());

    // A later message repeating the same grant keeps one evidence row.
    apply(
        &store,
        Receiver::Guest,
        &binding,
        &scoped(2, "conv-1"),
        &mut inbox,
    );
    assert_eq!(evidence_rows(), 1);

    // A different conversation id for the same label conflicts: the import
    // fails and leaves no event or evidence behind.
    let conflict = store.import(
        Receiver::Guest,
        &binding,
        &scoped(3, "conv-2"),
        now_epoch_i64(),
        |tx| inbox.insert(tx, &scoped(3, "conv-2")),
    );
    assert!(
        conflict
            .unwrap_err()
            .to_string()
            .contains("conflicts with its retained grant")
    );
    assert_eq!(evidence_rows(), 1);

    // Ungranted directed traffic retains nothing.
    apply(&store, Receiver::Guest, &binding, &ungranted, &mut inbox);
    assert_eq!(evidence_rows(), 1);

    // A replay reuses the committed event without touching evidence.
    let replay = apply(
        &store,
        Receiver::Guest,
        &binding,
        &scoped(1, "conv-1"),
        &mut inbox,
    );
    assert!(matches!(replay, Imported::Replay));
    assert_eq!(evidence_rows(), 1);
}

/// The host rejects a forged scoped marker at frame validation before any
/// grant resolution or import happens.
#[test]
fn host_import_rejects_forged_scoped_markers() {
    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    db.conn()
        .execute_batch("INSERT INTO instances (name, created_at) VALUES ('host', 1);")
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "host").unwrap();
    let member = HostIdentity::capture(&db, &identity).unwrap();
    let store = Store::initialize(&db).unwrap();
    let team = store.create_team(Some(&member)).unwrap();
    let source = store
        .reserve_worker(
            &team.id,
            Access::Host(&member),
            "source",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "source",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap()
        .binding;
    // Message::new refuses to build a conversation-bearing payload without
    // host routing, so forge past the constructor: the import path must
    // reject the malformed or addressed marker at frame validation (via the
    // size check) before the inbox grant resolution ever sees it.
    let forged = Message {
        digest: [0; 32],
        id: MessageId {
            origin: source.worker.clone(),
            sequence: 1,
        },
        payload: MessagePayload {
            assigned_result: false,
            expects_result: false,
            validation: Vec::new(),
            artifact: None,
            result: None,
            target: "host".into(),
            target_generation: Some(host_recipient_generation(db.conn(), "host", 1.0).unwrap()),
            sender_routing_generation: None,
            broadcast: false,
            thread: Some("work".into()),
            reply_to: None,
            conversation: Some("conv-1".into()),
            intent: Intent::Inform,
            text: "forged scope".into(),
        },
    };
    let mut inbox = HostInbox::new(&db, &store, &source);
    let failure = store
        .import(Receiver::Host, &source, &forged, now_epoch_i64(), |tx| {
            inbox.insert(tx, &forged)
        })
        .unwrap_err()
        .to_string();
    assert!(
        failure.contains("guest thread expansion requests carry no target or generation"),
        "unexpected rejection: {failure}"
    );
    assert_eq!(db.get_last_event_id(), 0);
}

/// Guest thread-only dispatch resolves a retained grant, queues one immutable
/// expansion request, and the host fans it out to the live creating host and
/// the other current guests over preserved wire identities. Ungranted
/// guests, foreign scopes, and stale generations are fenced; ordinary
/// directed sends stay untouched.
#[test]
fn guest_thread_only_dispatch_expands_to_current_members() {
    let root = tempfile::tempdir().unwrap();
    let host_db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    host_db
        .conn()
        .execute_batch(
            "INSERT INTO instances (name, created_at) VALUES ('host', 1), ('outsider', 2);",
        )
        .unwrap();
    let host_store = Store::initialize(&host_db).unwrap();
    let cap = |name| {
        HostIdentity::capture(
            &host_db,
            &crate::identity::resolve_from_name(&host_db, name).unwrap(),
        )
        .unwrap()
    };
    let creator = cap("host");
    let outsider = cap("outsider");
    let team = host_store.create_team(Some(&creator)).unwrap();
    let other_team = host_store.create_team(Some(&outsider)).unwrap();

    let guest_a = GuestNode::new(
        root.path(),
        "ga.db",
        &host_store,
        &team.id,
        Access::Host(&creator),
        "alpha",
        10.0,
    );
    let guest_b = GuestNode::new(
        root.path(),
        "gb.db",
        &host_store,
        &team.id,
        Access::Host(&creator),
        "bravo",
        20.0,
    );
    let ungranted = GuestNode::new(
        root.path(),
        "gc.db",
        &host_store,
        &team.id,
        Access::Host(&creator),
        "charlie",
        30.0,
    );
    let foreign = host_store
        .reserve_worker(
            &other_team.id,
            Access::Host(&outsider),
            "outside",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "vm-out",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap()
        .binding;
    guest_a.refresh_directory(&host_store, 2);
    guest_b.refresh_directory(&host_store, 2);
    ungranted.refresh_directory(&host_store, 2);
    let _ = &foreign;

    // The creating host seeds the conversation with both guests through
    // explicit threaded sends; the deliveries mint guest evidence.
    let host_sender = crate::identity::resolve_from_name(&host_db, "host").unwrap();
    let grant_envelope = crate::messages::MessageEnvelope {
        thread: Some("work".into()),
        ..Default::default()
    };
    for guest in [&guest_a, &guest_b] {
        crate::sandbox::outgoing::queue(
            &host_db,
            &host_sender,
            &guest.worker,
            "seed",
            &grant_envelope,
            None,
        )
        .unwrap();
        let mut inbox = HostInbox::new(&host_db, &host_store, &guest.worker.binding);
        bridge_step(&host_store, guest, 3, &mut inbox, false, true);
    }
    let conversation: String = host_db
        .conn()
        .query_row(
            "SELECT id FROM sandbox_conversations WHERE label = 'work'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let evidence = |db: &HcomDb| -> i64 {
        db.conn()
            .query_row(
                "SELECT count(*) FROM sandbox_guest_conversations",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(evidence(&guest_a.db), 1);
    assert_eq!(evidence(&guest_b.db), 1);
    assert_eq!(evidence(&ungranted.db), 0);

    let host_events = || -> i64 {
        host_db
            .conn()
            .query_row(
                "SELECT count(*) FROM events WHERE type = 'message'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };

    // An ungranted team guest cannot dispatch or fall through to any
    // ordinary membership.
    assert_eq!(
        run_cmd_send(
            &ungranted.db,
            "guest",
            &["send", "--thread", "work", "--", "guess"]
        ),
        1
    );
    assert_eq!(
        ungranted
            .store()
            .next_pending(&ungranted.worker.binding, now_epoch_i64())
            .unwrap(),
        None
    );

    // Guest bravo dispatches the retained thread; one immutable request is
    // queued for the host.
    assert_eq!(
        run_cmd_send(
            &guest_b.db,
            "guest",
            &["send", "--thread", "work", "--", "expanding"]
        ),
        0
    );
    let now = now_epoch_i64();
    let request = guest_b
        .store()
        .next_pending(&guest_b.worker.binding, now)
        .unwrap()
        .unwrap();
    assert_eq!(
        request.payload.conversation.as_deref(),
        Some(conversation.as_str())
    );
    assert_eq!(request.payload.thread.as_deref(), Some("work"));
    assert!(request.payload.target.is_empty());
    assert_eq!(request.payload.target_generation, None);
    assert_eq!(request.payload.sender_routing_generation, None);
    assert!(!request.payload.broadcast);
    let request_event_id: i64 = guest_b
        .db
        .conn()
        .query_row(
            "SELECT event_id FROM sandbox_outbox WHERE sequence = ?",
            [request.id.sequence],
            |row| row.get(0),
        )
        .unwrap();
    let request_journal = event(&guest_b.db, request_event_id);
    assert_eq!(
        request_journal["_sandbox"]["conversation"],
        json!(conversation)
    );

    // The host import resolves the grant and fans out atomically: the live
    // creator receives the ordinary event and alpha gets the verbatim
    // request over its own route.
    let before = host_events();
    let mut bravo_host_inbox = HostInbox::new(&host_db, &host_store, &guest_b.worker.binding);
    host_db
        .conn()
        .execute_batch(
            "CREATE TRIGGER reject_thread_forward BEFORE INSERT ON sandbox_outbox
         WHEN NEW.forwarded_sequence IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'thread forward fixture failure'); END;",
        )
        .unwrap();
    let rejected = host_store.import(
        Receiver::Host,
        &guest_b.worker.binding,
        &request,
        now_epoch_i64(),
        |tx| bravo_host_inbox.insert(tx, &request),
    );
    assert!(
        rejected
            .unwrap_err()
            .to_string()
            .contains("thread forward fixture failure")
    );
    assert_eq!(host_events(), before);
    assert!(
        host_store
            .next_pending(&guest_a.worker.binding, now_epoch_i64())
            .unwrap()
            .is_none()
    );
    host_db
        .conn()
        .execute_batch("DROP TRIGGER reject_thread_forward")
        .unwrap();
    bridge_step(
        &host_store,
        &guest_b,
        4,
        &mut bravo_host_inbox,
        false,
        false,
    );
    assert_eq!(host_events(), before + 1);
    let fanout: String = host_db
        .conn()
        .query_row(
            "SELECT data FROM events ORDER BY id DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let fanout: Value = serde_json::from_str(&fanout).unwrap();
    assert_eq!(fanout["from"], json!(guest_b.worker.binding.worker.worker));
    assert_eq!(fanout["delivered_to"], json!(["host"]));
    assert_eq!(
        fanout["queued_to"],
        json!([guest_a.worker.binding.worker.worker])
    );
    assert_eq!(fanout["_sandbox"]["conversation"], json!(conversation));
    assert_eq!(fanout["_sandbox"]["id"], json!(request.id));
    let hops: i64 = host_db
        .conn()
        .query_row(
            "SELECT count(*) FROM sandbox_outbox WHERE accepted = 0",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(hops, 1, "only the alpha hop is queued");

    // The grant-holding destination accepts the verbatim request; the wire
    // identity and digest survive the hop untouched, and no evidence is
    // minted by an expansion delivery.
    let mut host_inbox_a = HostInbox::new(&host_db, &host_store, &guest_a.worker.binding);
    bridge_step(&host_store, &guest_a, 5, &mut host_inbox_a, false, true);
    let alpha_event_id: i64 = guest_a
        .db
        .conn()
        .query_row(
            "SELECT event_id FROM sandbox_inbox WHERE worker = ? AND sequence = ?",
            rusqlite::params![request.id.origin.worker, request.id.sequence],
            |row| row.get(0),
        )
        .unwrap();
    let alpha_event = event(&guest_a.db, alpha_event_id);
    assert_eq!(alpha_event["_sandbox"]["id"], json!(request.id));
    assert_eq!(alpha_event["_sandbox"]["conversation"], json!(conversation));
    assert_eq!(alpha_event["thread"], json!("work"));
    let alpha_digest: Vec<u8> = guest_a
        .db
        .conn()
        .query_row(
            "SELECT digest FROM sandbox_inbox WHERE worker = ? AND sequence = ?",
            rusqlite::params![request.id.origin.worker, request.id.sequence],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(alpha_digest, request.digest.to_vec());
    assert_eq!(evidence(&guest_a.db), 1, "expansions mint no evidence");

    // Guest charlie holds no grant: the same expansion delivery is refused
    // at its inbox, and a replay on the host stays idempotent.
    let delivered = crate::sandbox::protocol::Message {
        digest: request.digest,
        id: request.id.clone(),
        payload: request.payload.clone(),
    };
    let charlie_store = ungranted.store();
    let charlie_failure = charlie_store
        .import(
            Receiver::Guest,
            &ungranted.worker.binding,
            &delivered,
            now_epoch_i64(),
            |tx| ungranted.inbox().insert(tx, &delivered),
        )
        .unwrap_err()
        .to_string();
    assert!(
        charlie_failure.contains("sandbox expansion delivery requires a retained grant"),
        "unexpected rejection: {charlie_failure}"
    );
    let replay = {
        let mut inbox = HostInbox::new(&host_db, &host_store, &guest_b.worker.binding);
        host_store
            .import(
                Receiver::Host,
                &guest_b.worker.binding,
                &request,
                now_epoch_i64(),
                |tx| inbox.insert(tx, &request),
            )
            .unwrap()
    };
    assert!(matches!(replay, crate::sandbox::store::Import::Replay(_)));
    assert_eq!(host_events(), before + 1);

    // Unknown or foreign scopes are rejected without a journal row, and a
    // guest cannot claim an addressed conversation grant.
    let forged_scope = crate::sandbox::protocol::Message::new(
        request.id.clone(),
        crate::sandbox::protocol::MessagePayload {
            conversation: Some("nonexistent".into()),
            ..request.payload.clone()
        },
    )
    .unwrap();
    let unknown = {
        let mut inbox = HostInbox::new(&host_db, &host_store, &guest_b.worker.binding);
        host_store
            .write(|tx| inbox.insert(tx, &forged_scope))
            .unwrap_err()
            .to_string()
    };
    assert!(
        unknown.contains("sandbox thread expansion is not granted for this source"),
        "unexpected rejection: {unknown}"
    );
    host_db
        .conn()
        .execute(
            "INSERT INTO sandbox_conversations (id, team, label) VALUES ('foreign', ?, 'work')",
            [&other_team.id],
        )
        .unwrap();
    let foreign_scope = crate::sandbox::protocol::Message::new(
        request.id.clone(),
        crate::sandbox::protocol::MessagePayload {
            conversation: Some("foreign".into()),
            ..request.payload.clone()
        },
    )
    .unwrap();
    let foreign = {
        let mut inbox = HostInbox::new(&host_db, &host_store, &guest_b.worker.binding);
        host_store
            .write(|tx| inbox.insert(tx, &foreign_scope))
            .unwrap_err()
            .to_string()
    };
    assert!(
        foreign.contains("sandbox thread expansion is not granted for this source"),
        "unexpected rejection: {foreign}"
    );
    let addressed_claim = crate::sandbox::protocol::Message::new(
        request.id.clone(),
        crate::sandbox::protocol::MessagePayload {
            conversation: Some(conversation.clone()),
            target: guest_a.worker.binding.worker.worker.clone(),
            target_generation: Some(guest_a.worker.binding.worker.generation.clone()),
            sender_routing_generation: Some("host-recipient".into()),
            ..request.payload.clone()
        },
    )
    .unwrap();
    let claimed = {
        let mut inbox = HostInbox::new(&host_db, &host_store, &guest_b.worker.binding);
        host_store
            .write(|tx| inbox.insert(tx, &addressed_claim))
            .unwrap_err()
            .to_string()
    };
    assert!(
        claimed.contains("guest cannot claim an addressed sandbox conversation"),
        "unexpected rejection: {claimed}"
    );
    assert_eq!(host_events(), before + 1);

    // A retired member is excluded from later expansions and its same-name
    // replacement never inherits the membership.
    host_store
        .retire_worker(Access::Host(&creator), &guest_a.worker.binding)
        .unwrap();
    let replacement = host_store
        .reserve_worker(
            &team.id,
            Access::Host(&creator),
            "alpha",
            Tool::Claude,
            Placement {
                gateway: "gateway",
                workspace: "default",
                sandbox: "vm-replacement",
                incarnation: &uuid::Uuid::new_v4().to_string(),
            },
        )
        .unwrap();
    assert_eq!(
        replacement.binding.worker.worker,
        guest_a.worker.binding.worker.worker
    );
    assert_eq!(
        run_cmd_send(
            &guest_b.db,
            "guest",
            &["send", "--thread", "work", "--", "expanding again"]
        ),
        0
    );
    let mut bravo_host_inbox = HostInbox::new(&host_db, &host_store, &guest_b.worker.binding);
    bridge_step(
        &host_store,
        &guest_b,
        6,
        &mut bravo_host_inbox,
        false,
        false,
    );
    let fanout: String = host_db
        .conn()
        .query_row(
            "SELECT data FROM events ORDER BY id DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let fanout: Value = serde_json::from_str(&fanout).unwrap();
    assert_eq!(fanout["delivered_to"], json!(["host"]));
    assert!(
        fanout["queued_to"].is_null(),
        "stale and replacement members are excluded: {fanout}"
    );
}

#[test]
fn exited_guest_worker_reports_stopped_declines_work_and_keeps_mail() {
    let root = tempfile::tempdir().unwrap();
    let host = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    let store = Store::initialize(&host).unwrap();
    let team = store.create_team(None).unwrap();
    let access = Access::Controller(team.external_controller.as_ref().unwrap());
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &store,
        &team.id,
        access,
        "worker",
        1.0,
    );
    let binding = &guest.worker.binding;
    let sender = Origin {
        worker: "host".into(),
        generation: "one".into(),
        incarnation: uuid::Uuid::new_v4().to_string(),
    };
    let outcome = |message: &Message| guest.store().write(|tx| guest.inbox().insert(tx, message));

    // Before the guest launches its worker, a missing row stays an error.
    guest
        .db
        .conn()
        .execute("DELETE FROM instances WHERE name = 'guest'", [])
        .unwrap();
    let missing = guest
        .store()
        .write(|tx| guest.inbox().observe(tx, None))
        .unwrap_err();
    assert!(
        missing.to_string().contains("worker is missing"),
        "{missing}"
    );

    // Another generation's launch does not end this worker.
    guest
        .db
        .conn()
        .execute(
            "INSERT INTO sandbox_guest_preparation VALUES (1, 'guest', 9.0, 5)",
            [],
        )
        .unwrap();
    assert!(
        guest
            .store()
            .write(|tx| guest.inbox().observe(tx, None))
            .is_err()
    );

    // Launched, then exited, with a final still waiting for the host:
    // the stop is held back until that send is settled.
    guest
        .db
        .conn()
        .execute(
            "UPDATE sandbox_guest_preparation SET local_created_at = 1.0",
            [],
        )
        .unwrap();
    let route = serde_json::to_string(binding).unwrap();
    guest
        .db
        .conn()
        .execute(
            "INSERT INTO sandbox_outbox (sequence, origin_worker, origin_generation, route, digest,
                 message, event_id, wire_bytes, expires_at)
             VALUES (1, ?1, ?2, ?3, zeroblob(32), '{}', 1, 1, 9223372036854775807)",
            params![binding.worker.worker, binding.worker.generation, route],
        )
        .unwrap();
    assert_eq!(
        guest
            .store()
            .write(|tx| guest.inbox().observe(tx, None))
            .unwrap(),
        (false, Some(Activity::Inactive))
    );
    guest
        .db
        .conn()
        .execute("UPDATE sandbox_outbox SET accepted = 1", [])
        .unwrap();
    assert_eq!(
        guest
            .store()
            .write(|tx| guest.inbox().observe(tx, None))
            .unwrap(),
        (false, Some(Activity::Stopped))
    );

    let mut work = addressed(
        message(sender.clone(), 1, &binding.worker.worker),
        &binding.worker.generation,
    );
    work.payload.assigned_result = true;
    work.payload.sender_routing_generation = Some("host-routing".into());
    let work = Message::new(work.id, work.payload).unwrap();
    assert!(
        outcome(&work)
            .unwrap_err()
            .is::<crate::sandbox::store::WorkerEnded>()
    );
    let mut request = addressed(
        message(sender.clone(), 2, &binding.worker.worker),
        &binding.worker.generation,
    );
    request.payload.expects_result = true;
    let request = Message::new(request.id, request.payload).unwrap();
    assert!(
        outcome(&request)
            .unwrap_err()
            .is::<crate::sandbox::store::WorkerEnded>()
    );

    // Ordinary mail waits in the inbox, as it would for a stopped local agent.
    let mail = addressed(
        message(sender, 3, &binding.worker.worker),
        &binding.worker.generation,
    );
    let event_id = outcome(&mail).unwrap();
    let stored = event(&guest.db, event_id);
    assert_eq!(stored["text"], json!("hello"));
    assert_eq!(stored["delivered_to"], json!([]));
    assert_eq!(stored["queued_to"], json!(["guest"]));
}

#[test]
fn result_wait_reads_guest_stop_and_final_from_one_snapshot() {
    use crate::sandbox::{ReportState, ReportWait};

    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1)",
            [],
        )
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "owner").unwrap();
    let owner = HostIdentity::capture(&db, &identity).unwrap();
    let host = Store::initialize(&db).unwrap();
    let team = host.create_team(Some(&owner)).unwrap();
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host,
        &team.id,
        Access::Host(&owner),
        "worker",
        2.0,
    );
    let binding = &guest.worker.binding;
    let cursor = db.get_last_event_id();
    let target = format!("@{}", binding.worker.worker);
    assert_eq!(
        run_cmd_send(
            &db,
            "owner",
            &[
                "send", "--intent", "request", "--thread", "work", &target, "--", "do work"
            ],
        ),
        0
    );
    let wait = ReportWait::resolve(&db, &binding.worker.worker, "work", cursor, Some(&identity))
        .unwrap()
        .unwrap();
    let attached = host.attach_bridge(binding, 3).unwrap();
    attached
        .record_bridge_observation(binding, 3, None, false, Some(Activity::Listening))
        .unwrap();
    assert!(matches!(wait.poll(&db).unwrap(), ReportState::Pending));
    attached
        .record_bridge_observation(binding, 3, None, false, Some(Activity::Stopped))
        .unwrap();
    assert!(matches!(wait.poll(&db).unwrap(), ReportState::Missing));

    attached
        .record_bridge_observation(binding, 3, None, false, Some(Activity::Listening))
        .unwrap();
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let writer = HcomDb::open_at(db.path()).unwrap();
    let binding = binding.clone();
    let mut injected = false;
    db.conn()
        .authorizer(Some(move |context: AuthContext<'_>| {
            if !injected
                && matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "sandbox_bridge_activity",
                        ..
                    }
                )
            {
                injected = true;
                // This statement is prepared after the waiter read its ledger.
                // Another connection commits the final and then the stopped observation.
                let id = json!({"origin": binding.worker, "sequence": 1});
                writer
                    .with_immediate_transaction(|tx| {
                        tx.execute(
                            "INSERT INTO events (timestamp, type, instance, data)
                             VALUES (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), 'message', ?1, ?2)",
                            params![
                                binding.worker.worker,
                                json!({"text": "finished", "_sandbox": {
                                    "id": id, "result": "completed"
                                }})
                                .to_string()
                            ],
                        )?;
                        tx.execute(
                            "UPDATE sandbox_result_requests SET final_event = ?1, final_id = ?2",
                            params![tx.last_insert_rowid(), id.to_string()],
                        )?;
                        Ok(())
                    })
                    .unwrap();
                writer
                    .conn()
                    .execute(
                        "UPDATE sandbox_bridge_activity SET activity = 'stopped'",
                        [],
                    )
                    .unwrap();
            }
            Authorization::Allow
        }))
        .unwrap();
    assert!(matches!(wait.poll(&db).unwrap(), ReportState::Pending));
    db.conn()
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    let ReportState::Accepted(final_report) = wait.poll(&db).unwrap() else {
        panic!("the next snapshot must see the final even when the guest has stopped");
    };
    assert_eq!(final_report["data"]["message"], "finished");
}

#[test]
fn exited_guest_worker_declines_a_new_assignment_over_the_bridge() {
    use crate::sandbox::{ReportState, ReportWait};

    let root = tempfile::tempdir().unwrap();
    let db = HcomDb::open_at(&root.path().join("host.db")).unwrap();
    db.conn()
        .execute(
            "INSERT INTO instances (name, created_at) VALUES ('owner', 1)",
            [],
        )
        .unwrap();
    let identity = crate::identity::resolve_from_name(&db, "owner").unwrap();
    let owner = HostIdentity::capture(&db, &identity).unwrap();
    let host = Store::initialize(&db).unwrap();
    let team = host.create_team(Some(&owner)).unwrap();
    let guest = GuestNode::new(
        root.path(),
        "guest.db",
        &host,
        &team.id,
        Access::Host(&owner),
        "worker",
        2.0,
    );
    let binding = &guest.worker.binding;
    guest
        .db
        .conn()
        .execute_batch(
            "DELETE FROM instances WHERE name = 'guest';
             INSERT INTO sandbox_guest_preparation VALUES (1, 'guest', 2.0, 5);",
        )
        .unwrap();
    let cursor = db.get_last_event_id();
    let target = format!("@{}", binding.worker.worker);
    assert_eq!(
        run_cmd_send(
            &db,
            "owner",
            &[
                "send", "--intent", "request", "--thread", "work", &target, "--", "do work"
            ],
        ),
        0
    );
    let wait = ReportWait::resolve(&db, &binding.worker.worker, "work", cursor, Some(&identity))
        .unwrap()
        .unwrap();
    let mut inbox = HostInbox::new(&db, &host, binding);
    bridge_step(&host, &guest, 2, &mut inbox, false, true);
    assert!(matches!(
        wait.poll(&db).unwrap(),
        ReportState::AssignmentDeclined
    ));
    let guest_messages: i64 = guest
        .db
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM events WHERE type = 'message'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(guest_messages, 0);
}
