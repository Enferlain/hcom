use anyhow::{Context, Result, ensure};
use rusqlite::OptionalExtension;
use serde_json::json;

use crate::db::HcomDb;
use crate::messages::{MessageEnvelope, MessageIntent};
use crate::shared::SenderIdentity;
use crate::shared::time::now_epoch_i64;

use super::controller::{Forwarding, forwarding_after_commit};
use super::directory::{
    HostIdentity, Worker, check_initial_requester, check_sender, host_recipient_generation,
};
use super::protocol::{Intent, Message, MessageId, MessagePayload, validate_message_text};
use super::results::ArtifactPolicy;
use super::store::{BatchHop, Delivery, Store};

#[derive(Debug)]
pub(crate) struct Queued {
    pub event_id: i64,
    pub queued_to: Vec<String>,
    pub display_target: String,
    pub broadcast: bool,
    pub escaped_controls: bool,
    pub forwarding: &'static str,
    pub forwarding_reason: Option<String>,
    pub initial_request: Option<MessageId>,
}

#[derive(Default)]
struct Assignment {
    initial: bool,
    artifacts: Option<ArtifactPolicy>,
}

pub(super) fn wire_text(text: &str) -> Result<String> {
    let text = text.replace("\r\n", "\n");
    validate_message_text(&text)?;
    Ok(text)
}

pub(super) fn wire_intent(envelope: &MessageEnvelope) -> Intent {
    match envelope.intent.unwrap_or(MessageIntent::Inform) {
        MessageIntent::Request => Intent::Request,
        MessageIntent::Inform => Intent::Inform,
        MessageIntent::Ack => Intent::Ack,
    }
}

pub(crate) fn queue(
    db: &HcomDb,
    sender: &SenderIdentity,
    worker: &Worker,
    text: &str,
    envelope: &MessageEnvelope,
    reply_event: Option<i64>,
) -> Result<Queued> {
    queue_request(
        db,
        sender,
        worker,
        text,
        envelope,
        reply_event,
        Assignment::default(),
    )
}

pub(crate) fn queue_assignment(
    db: &HcomDb,
    sender: &SenderIdentity,
    worker: &Worker,
    text: &str,
    envelope: &MessageEnvelope,
    initial: bool,
    artifacts: Option<ArtifactPolicy>,
) -> Result<Queued> {
    ensure!(
        envelope.intent == Some(MessageIntent::Request)
            && envelope.thread.is_some()
            && envelope.reply_to.is_none(),
        "sandbox assignment requires a new threaded request"
    );
    queue_request(
        db,
        sender,
        worker,
        text,
        envelope,
        None,
        Assignment { initial, artifacts },
    )
}

fn queue_request(
    db: &HcomDb,
    sender: &SenderIdentity,
    worker: &Worker,
    text: &str,
    envelope: &MessageEnvelope,
    reply_event: Option<i64>,
    assignment: Assignment,
) -> Result<Queued> {
    let Assignment { initial, artifacts } = assignment;
    let text = wire_text(text)?;
    ensure!(
        envelope.bundle_id.is_none(),
        "sandbox sends do not support host bundles"
    );
    ensure!(
        envelope.reply_to.is_none() || reply_event.is_some(),
        "sandbox reply event was not found"
    );

    let host = HostIdentity::capture(db, sender)?;
    let binding = &worker.binding;
    let target = binding.worker.worker.as_str();
    check_sender(db.conn(), &binding.team, &host)?;
    let store = Store::initialize(db)?;
    let origin = host.origin(store.incarnation());
    let route = serde_json::to_string(binding)?;
    let intent = wire_intent(envelope);
    let resolve_reply = || -> Result<Option<MessageId>> {
        let Some(event) = reply_event else {
            return Ok(None);
        };
        let row: Option<(String, Option<String>)> = db
            .conn()
            .query_row(
                "SELECT json_extract(data, '$._sandbox.id'), json_extract(data, '$.intent')
               FROM events
              WHERE id = ?1 AND type = 'message'
                AND json_extract(data, '$._sandbox.team') = ?2
                AND json_extract(data, '$.thread') IS ?3
                AND (
                    (instance = ?4 AND json_extract(data, '$._sandbox.id.origin.generation') = ?6
                     AND EXISTS (SELECT 1 FROM sandbox_outbox WHERE event_id = ?1 AND route = ?7))
                    OR
                    (instance = ?5 AND json_extract(data, '$._sandbox.id.origin.generation') = ?8
                     AND json_extract(data, '$._sandbox.id.origin.incarnation') = ?9
                     AND (json_extract(data, '$._sandbox.recipient_created_at') = ?10
                          OR (json_type(data, '$._sandbox.recipient_created_ats') = 'object'
                              AND EXISTS (
                                  SELECT 1 FROM json_each(data, '$._sandbox.recipient_created_ats') r
                                   WHERE r.key = ?4 AND r.value = ?10)))
                     AND EXISTS (
                        SELECT 1 FROM json_each(data, '$.delivered_to') WHERE value = ?4))
                )",
                rusqlite::params![
                    event,
                    binding.team,
                    envelope.thread,
                    sender.name,
                    target,
                    origin.generation,
                    route,
                    binding.worker.generation,
                    binding.worker.incarnation,
                    host.created_at(),
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let (id, parent_intent) = row.context("sandbox reply is not in this conversation")?;
        ensure!(
            intent != Intent::Ack || !matches!(parent_intent.as_deref(), Some("ack" | "inform")),
            "sandbox acknowledgment cannot reply to an acknowledgment or inform"
        );
        Ok(Some(serde_json::from_str(&id)?))
    };

    let mut event_id = 0;
    let message = store.enqueue_host_batch(
        now_epoch_i64(),
        |tx, _sequence| {
            // The store transaction fences the destination and decides the
            // grant before the payload digest: an explicit thread seeds (or
            // expands) the team conversation here, and only a granted send
            // carries its opaque conversation id. A sender without the
            // participant grant proceeds without joining, so inherited-thread
            // replies keep working and a guessed label cannot adopt
            // membership. Replies never seed or expand at all: inheriting a
            // parent's display label must not mint a grant, and a reply to a
            // guest keeps that guest outside every conversation.
            if initial {
                check_initial_requester(tx, binding, &host)?;
            } else {
                check_sender(tx, &binding.team, &host)?;
            }
            let conversation = if reply_event.is_none() {
                match envelope.thread.as_deref() {
                    Some(label) => {
                        super::conversation::seed_directed(tx, &binding.team, label, &host, worker)?
                    }
                    None => None,
                }
            } else {
                None
            };
            let payload = MessagePayload {
                assigned_result: false,
                expects_result: false,
                validation: Vec::new(),
                artifact: None,
                result: None,
                target: target.into(),
                target_generation: Some(binding.worker.generation.clone()),
                sender_routing_generation: Some(host_recipient_generation(
                    tx,
                    &sender.name,
                    host.created_at(),
                )?),
                broadcast: false,
                thread: envelope.thread.clone(),
                reply_to: resolve_reply()?,
                intent,
                text: text.clone(),
                conversation,
            };
            Ok((
                (),
                origin.clone(),
                vec![BatchHop {
                    route: binding.clone(),
                    payload,
                }],
            ))
        },
        |tx, (), messages| {
            let message = messages
                .first()
                .context("sandbox send produced no payload")?;
            ensure!(
                resolve_reply()? == message.payload.reply_to,
                "sandbox reply changed during enqueue"
            );
            let mut data = json!({
                "from": sender.name,
                "sender_kind": "instance",
                "scope": "mentions",
                "text": message.payload.text,
                "mentions": [],
                "delivered_to": [],
                "queued_to": [target],
                "intent": intent,
                "_sandbox": {"team": binding.team, "id": message.id},
            });
            if let Some(conversation) = &message.payload.conversation {
                data["_sandbox"]["conversation"] = json!(conversation);
            }
            if message.payload.assigned_result {
                data["_sandbox"]["assigned_result"] = json!(true);
            }
            if initial {
                super::results::register_initial(tx, binding, message)?;
                data["_sandbox"]["initial_prompt"] = json!(true);
            }
            if let Some(policy) = artifacts {
                super::results::declare_artifacts(tx, binding, message, policy)?;
                data["_sandbox"]["artifacts_required"] = json!(policy.required());
            }
            if let Some(thread) = &envelope.thread {
                data["thread"] = json!(thread);
            }
            if let Some(reply) = reply_event {
                data["reply_to"] = json!(reply.to_string());
                data["reply_to_local"] = json!(reply);
            }
            event_id = db.insert_event_row("message", &sender.name, &data, None)?;
            Ok(event_id)
        },
    );
    let initial_request = match message {
        Ok(message) => {
            // Publish only after committing the request and its reservation.
            crate::notify::wake_observers(db);
            initial.then_some(message.id)
        }
        Err(error) if initial && error.is::<super::results::InitialRequestExists>() => {
            let (saved_event, saved_id) = store.write(|tx| {
                store.check_binding(tx, binding)?;
                check_initial_requester(tx, binding, &host)?;
                let (saved_event, saved_id, encoded, artifacts_required): (
                    i64, String, String, Option<bool>,
                ) = tx
                    .query_row(
                        "SELECT r.request_event, i.request, o.message, a.required
                     FROM sandbox_initial_requests i
                     JOIN sandbox_result_requests r ON r.route = i.route AND r.request = i.request
                     JOIN sandbox_outbox o ON o.route = r.route AND o.event_id = r.request_event
                     LEFT JOIN sandbox_result_artifacts a ON a.request = r.request AND a.route = r.route
                     WHERE i.route = ?",
                        [&route],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                    .optional()?
                    .context("sandbox initial request evidence is unavailable")?;
                let saved: Message = serde_json::from_str(&encoded)?;
                saved.validate()?;
                ensure!(
                    serde_json::to_string(&saved.id)? == saved_id
                        && saved.id.origin == origin
                        && saved.payload.assigned_result
                        && saved.payload.target == target
                        && saved.payload.target_generation.as_deref()
                            == Some(binding.worker.generation.as_str())
                        && saved.payload.reply_to.is_none()
                        && saved.payload.thread == envelope.thread
                        && saved.payload.text == text
                        && artifacts_required == artifacts.map(ArtifactPolicy::required),
                    "sandbox initial request differs from the committed assignment"
                );
                match store.delivery_on(tx, &saved.id, now_epoch_i64())? {
                    Some(Delivery::Pending | Delivery::Accepted) => {}
                    Some(Delivery::AwaitingExpiry | Delivery::Expired) => {
                        anyhow::bail!("sandbox initial request {saved_id} expired");
                    }
                    Some(Delivery::Rejected) => {
                        anyhow::bail!("sandbox initial request {saved_id} was rejected");
                    }
                    None => {
                        anyhow::bail!("sandbox initial request {saved_id} has no delivery state")
                    }
                }
                Ok((saved_event, saved.id))
            })?;
            event_id = saved_event;
            Some(saved_id)
        }
        Err(error) => return Err(error),
    };
    let (forwarding, forwarding_reason) = match forwarding_after_commit(&store) {
        Forwarding::ControllerReady(_) => ("pending", None),
        Forwarding::Disabled => ("disabled", None),
        Forwarding::Deferred(reason) => ("deferred", Some(reason)),
    };
    Ok(Queued {
        event_id,
        queued_to: vec![target.to_owned()],
        display_target: target.to_owned(),
        broadcast: false,
        escaped_controls: false,
        forwarding,
        forwarding_reason,
        initial_request,
    })
}
