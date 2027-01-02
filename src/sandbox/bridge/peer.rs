use std::collections::VecDeque;
use std::io::{Read, Write};
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};

use crate::sandbox::admission::QuotaExceeded;
use crate::sandbox::openshell::ROTATION_BYTES;
use crate::sandbox::protocol::{
    Binding, Connection, Frame, FrameBody, MAX_ENCODED_FRAME, MessageId, ObservationKey, Receiver,
    TeamPeer, VERSION, write_frame,
};
use crate::sandbox::results::{InvalidFinal, MissingReturnReservation};
use crate::sandbox::store::{Import, Store, WorkerEnded};
use crate::shared::time::now_epoch_i64;

use super::Inbound;
use super::wire::{Input, Reader, try_write};

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub rotation: u64,
    pub lifetime: Duration,
    pub progress: Duration,
    pub drain: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            rotation: ROTATION_BYTES,
            lifetime: Duration::from_secs(5 * 60),
            progress: Duration::from_secs(15),
            drain: Duration::from_secs(5),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteKind {
    Hello,
    DirectoryUpdate,
    Payload,
    Receipt,
    ObservationRequest,
    ObservationResponse,
    ArtifactRequest,
    ArtifactAuthorization,
    Close,
}

struct PendingWrite {
    bytes: Vec<u8>,
    offset: usize,
    kind: WriteKind,
}

struct Outstanding {
    id: MessageId,
    digest: [u8; 32],
    guest_can_decline: bool,
    sent: bool,
    deadline: Instant,
}

struct Observation {
    requested: Option<(i64, ObservationKey)>,
    sent: bool,
    deadline: Instant,
}

struct ArtifactRequest {
    transfer_id: String,
    offset: Option<u64>,
    sent: bool,
    deadline: Instant,
}

pub(super) struct Peer<'store, 'db> {
    store: &'store Store<'db>,
    attached: Option<Store<'db>>,
    binding: Binding,
    receiver: Receiver,
    epoch: i64,
    connection: Connection,
    reader: Reader,
    writes: VecDeque<PendingWrite>,
    outstanding: Option<Outstanding>,
    observation: Option<Observation>,
    next_observation: Option<Instant>,
    artifact_request: Option<ArtifactRequest>,
    next_artifact_check: Instant,
    directory: Option<Vec<TeamPeer>>,
    next_directory_check: Instant,
    incoming_credit_used: bool,
    ready: bool,
    pub remote_closed: bool,
    pub input_eof: bool,
    pub close_written: bool,
    pub draining: Option<Instant>,
    rotate: bool,
    completed_rotation: bool,
    started: Instant,
    read_deadline: Option<Instant>,
    write_deadline: Option<Instant>,
    next_queue_check: Instant,
    next_fence_check: Instant,
    input_limit: Option<u64>,
    input_bytes: u64,
    limits: Limits,
}

impl<'store, 'db> Peer<'store, 'db> {
    pub(super) fn new(
        store: &'store Store<'db>,
        binding: &Binding,
        epoch: i64,
        receiver: Receiver,
        input_limit: Option<u64>,
        limits: Limits,
        directory: Option<Vec<TeamPeer>>,
    ) -> Result<Self> {
        let now = Instant::now();
        let mut peer = Self {
            store,
            attached: None,
            binding: binding.clone(),
            receiver,
            epoch,
            connection: Connection::new(binding.clone(), epoch, receiver)?,
            reader: Reader::default(),
            writes: VecDeque::new(),
            outstanding: None,
            observation: None,
            next_observation: None,
            artifact_request: None,
            next_artifact_check: now,
            directory: if matches!(receiver, Receiver::Host) {
                directory.clone()
            } else {
                None
            },
            next_directory_check: now,
            incoming_credit_used: false,
            ready: false,
            remote_closed: false,
            input_eof: false,
            close_written: false,
            draining: None,
            rotate: false,
            completed_rotation: false,
            started: now,
            read_deadline: None,
            write_deadline: None,
            next_queue_check: now,
            next_fence_check: now,
            input_limit,
            input_bytes: 0,
            limits,
        };
        if matches!(receiver, Receiver::Host) {
            peer.attach()?;
            peer.queue_hello(directory)?;
        }
        Ok(peer)
    }

    pub(super) fn rotating(&self) -> bool {
        self.rotate
    }

    pub(super) fn complete_rotation(&mut self) {
        self.completed_rotation = true;
    }

    pub(super) fn enable_observation(&mut self) {
        self.next_observation = Some(Instant::now() + Duration::from_secs(2));
    }
    pub(super) fn is_ready(&self) -> bool {
        self.ready
    }

    pub(super) fn binding_and_epoch(&self) -> (&Binding, i64) {
        (&self.binding, self.epoch)
    }

    #[cfg(test)]
    pub(super) fn receipt_pending(&self) -> bool {
        self.writes
            .iter()
            .any(|write| write.kind == WriteKind::Receipt)
    }

    pub(super) fn start_clock(&mut self) {
        self.started = Instant::now();
        self.next_queue_check = self.started;
        self.next_directory_check = self.started;
        self.write_deadline =
            (!self.writes.is_empty()).then_some(self.started + self.limits.progress);
    }

    fn attach(&mut self) -> Result<()> {
        self.attached = Some(self.store.attach_bridge(&self.binding, self.epoch)?);
        Ok(())
    }

    fn encode(&self, body: FrameBody) -> Result<Vec<u8>> {
        let frame = Frame {
            version: VERSION,
            epoch: self.epoch,
            binding: self.binding.clone(),
            body,
        };
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &frame)?;
        Ok(bytes)
    }

    pub(super) fn reserve_host_input(&mut self, bytes: usize) -> Result<()> {
        if let Some(allowance) = self.input_limit {
            self.input_bytes += bytes as u64;
            ensure!(
                self.input_bytes <= allowance,
                "sandbox bridge exhausted qualified stdin allowance"
            );
        }
        Ok(())
    }

    fn queue(&mut self, kind: WriteKind, bytes: Vec<u8>) -> Result<()> {
        self.reserve_host_input(bytes.len())?;
        if self.writes.is_empty() {
            self.write_deadline = Some(Instant::now() + self.limits.progress);
        }
        self.writes.push_back(PendingWrite {
            bytes,
            offset: 0,
            kind,
        });
        Ok(())
    }

    fn queue_hello(&mut self, directory: Option<Vec<TeamPeer>>) -> Result<()> {
        let bytes = self.encode(FrameBody::Hello {
            max_frame_bytes: MAX_ENCODED_FRAME,
            directory,
        })?;
        self.queue(WriteKind::Hello, bytes)
    }

    pub(super) fn begin_drain(&mut self, rotate: bool) -> Result<()> {
        if self.draining.is_none() {
            self.draining = Some(Instant::now() + self.limits.drain);
            self.rotate = rotate;
            let bytes = self.encode(FrameBody::Close)?;
            self.queue(WriteKind::Close, bytes)?;
        }
        Ok(())
    }

    pub(super) fn check(&mut self) -> Result<()> {
        let now = Instant::now();
        if let Some(store) = &self.attached
            && (now >= self.next_fence_check || !self.writes.is_empty())
        {
            store.check_bridge()?;
            self.next_fence_check = now + Duration::from_millis(40);
        }
        if let Some(deadline) = self.draining {
            ensure!(now < deadline, "sandbox bridge drain timed out");
        } else {
            ensure!(
                self.ready || now < self.started + self.limits.progress,
                "sandbox bridge handshake timed out"
            );
            ensure!(
                !self.read_deadline.is_some_and(|deadline| now >= deadline),
                "sandbox bridge frame read timed out"
            );
            ensure!(
                !self.write_deadline.is_some_and(|deadline| now >= deadline),
                "sandbox bridge write timed out"
            );
            ensure!(
                !self
                    .outstanding
                    .as_ref()
                    .is_some_and(|send| now >= send.deadline),
                "sandbox bridge receipt timed out"
            );
            ensure!(
                !self
                    .observation
                    .as_ref()
                    .is_some_and(|query| now >= query.deadline),
                "sandbox bridge observation timed out"
            );
            ensure!(
                !self
                    .artifact_request
                    .as_ref()
                    .is_some_and(|request| now >= request.deadline),
                "sandbox artifact request timed out"
            );
        }
        Ok(())
    }

    pub(super) fn poll_outbox(&mut self) -> Result<bool> {
        if !self.ready || self.draining.is_some() || self.input_eof {
            return Ok(false);
        }
        let now = Instant::now();
        if now >= self.started + self.limits.lifetime {
            ensure!(
                matches!(self.receiver, Receiver::Host),
                "sandbox bridge host did not rotate"
            );
            self.begin_drain(true)?;
            return Ok(true);
        }
        if self.outstanding.is_some() || now < self.next_queue_check {
            return Ok(false);
        }
        let store = self.attached.as_ref().expect("handshake attaches bridge");
        let now_epoch = now_epoch_i64();
        if matches!(self.receiver, Receiver::Guest) {
            store.expire_guest_pending_if_due(now_epoch)?;
        }
        let Some(message) = store.next_pending(&self.binding, now_epoch)? else {
            self.next_queue_check = now + Duration::from_millis(40);
            return Ok(false);
        };
        // Ensure a newly joined sender is present in the guest directory before
        // delivering its message over the same FIFO bridge stream.
        if matches!(self.receiver, Receiver::Host) {
            self.next_directory_check = now;
            self.poll_directory()?;
            if self.draining.is_some() {
                return Ok(true);
            }
        }
        let outstanding = Outstanding {
            id: message.id.clone(),
            digest: message.digest,
            guest_can_decline: matches!(self.receiver, Receiver::Host)
                && (message.payload.expects_result
                    || message.payload.assigned_result
                    || message.payload.result.is_some()),
            sent: false,
            deadline: now + self.limits.progress,
        };
        let bytes = self.encode(match self.receiver {
            Receiver::Host if message.payload.expects_result => {
                FrameBody::DeliverAssignment(message)
            }
            Receiver::Host => FrameBody::Deliver(message),
            Receiver::Guest => FrameBody::Send(message),
        })?;
        if self.input_limit.is_some()
            && self.input_bytes + bytes.len() as u64 > self.limits.rotation
        {
            self.begin_drain(true)?;
        } else {
            self.queue(WriteKind::Payload, bytes)?;
            self.outstanding = Some(outstanding);
        }
        Ok(true)
    }

    /// Push a fresh team directory snapshot to a connected guest when team
    /// membership changes (e.g. a peer joins or retires after `Hello`).
    pub(super) fn poll_directory(&mut self) -> Result<bool> {
        let now = Instant::now();
        if !matches!(self.receiver, Receiver::Host)
            || !self.ready
            || self.draining.is_some()
            || self.input_eof
            || now < self.next_directory_check
            || self
                .writes
                .iter()
                .any(|write| write.kind == WriteKind::DirectoryUpdate)
        {
            return Ok(false);
        }
        self.next_directory_check = now + Duration::from_millis(250);
        let store = self.attached.as_ref().expect("handshake attaches bridge");
        let latest = store.snapshot_directory(&self.binding)?;
        if latest == self.directory || (latest.is_none() && self.directory.is_some()) {
            return Ok(false);
        }
        let bytes = self.encode(FrameBody::UpdateDirectory {
            directory: latest.clone(),
        })?;
        if self.input_limit.is_some()
            && self.input_bytes + bytes.len() as u64 > self.limits.rotation
        {
            self.begin_drain(true)?;
        } else {
            self.queue(WriteKind::DirectoryUpdate, bytes)?;
            self.directory = latest;
        }
        Ok(true)
    }

    pub(super) fn poll_observation(&mut self) -> Result<bool> {
        let now = Instant::now();
        if !matches!(self.receiver, Receiver::Host)
            || !self.ready
            || self.draining.is_some()
            || self.input_eof
            || self.observation.is_some()
            || self.next_observation.is_none_or(|due| now < due)
        {
            return Ok(false);
        }
        let store = self.attached.as_ref().expect("handshake attaches bridge");
        let requested = store.observation_query(&self.binding)?;
        let bytes = self.encode(FrameBody::Observe {
            key: requested.as_ref().map(|(_, key)| key.clone()),
        })?;
        if self.input_limit.is_some()
            && self.input_bytes + bytes.len() as u64 > self.limits.rotation
        {
            self.begin_drain(true)?;
        } else {
            self.queue(WriteKind::ObservationRequest, bytes)?;
            self.observation = Some(Observation {
                requested,
                sent: false,
                deadline: now + self.limits.progress,
            });
        }
        Ok(true)
    }

    pub(super) fn poll_artifact_request(&mut self) -> Result<bool> {
        let now = Instant::now();
        if !matches!(self.receiver, Receiver::Guest)
            || !self.ready
            || self.draining.is_some()
            || self.input_eof
            || self.artifact_request.is_some()
            || now < self.next_artifact_check
        {
            return Ok(false);
        }
        self.next_artifact_check = now + Duration::from_millis(40);
        let store = self.attached.as_ref().expect("handshake attaches bridge");
        let Some(request) = store.pending_artifact_request(&self.binding)? else {
            return Ok(false);
        };
        let transfer_id = request.transfer_id;
        let body = if let Some(offset) = request.offset {
            self.next_artifact_check = now + Duration::from_millis(400);
            FrameBody::ArtifactFetch {
                transfer_id: transfer_id.clone(),
                offset,
            }
        } else {
            FrameBody::ArtifactRequest {
                transfer_id: transfer_id.clone(),
            }
        };
        let bytes = self.encode(body)?;
        self.queue(WriteKind::ArtifactRequest, bytes)?;
        self.artifact_request = Some(ArtifactRequest {
            transfer_id,
            offset: request.offset,
            sent: false,
            deadline: now + self.limits.progress,
        });
        Ok(true)
    }

    fn check_artifact_credit(&self) -> Result<()> {
        ensure!(
            !self
                .writes
                .iter()
                .any(|write| write.kind == WriteKind::ArtifactAuthorization),
            "sandbox bridge exceeded artifact request credit"
        );
        Ok(())
    }

    fn send_artifact_response(&mut self, body: FrameBody) -> Result<()> {
        let bytes = self.encode(body)?;
        if self.input_limit.is_some()
            && self.input_bytes + bytes.len() as u64 > self.limits.rotation
        {
            // The guest will pull again at its last committed offset after rotation.
            self.begin_drain(true)
        } else {
            self.queue(WriteKind::ArtifactAuthorization, bytes)
        }
    }

    fn match_artifact_response(&mut self, transfer_id: &str, offset: Option<u64>) -> Result<()> {
        ensure!(
            self.artifact_request
                .take()
                .is_some_and(|request| request.sent
                    && request.transfer_id == transfer_id
                    && request.offset == offset),
            "sandbox artifact response does not match the outstanding request"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn poll_directory_now(&mut self) -> Result<bool> {
        self.next_directory_check = Instant::now();
        self.poll_directory()
    }

    #[cfg(test)]
    pub(super) fn observe_now(&mut self) -> Result<bool> {
        self.next_observation = Some(Instant::now());
        self.poll_observation()
    }

    pub(super) fn write_step(&mut self, output: &mut impl Write) -> Result<bool> {
        let Some(write) = self.writes.front_mut() else {
            return Ok(false);
        };
        let count = try_write(output, &write.bytes[write.offset..])?;
        if count == 0 {
            return Ok(false);
        }
        write.offset += count;
        if write.offset == write.bytes.len() {
            self.write_deadline = if self.writes.len() > 1 {
                Some(Instant::now() + self.limits.progress)
            } else {
                None
            };
            match self.writes.pop_front().expect("nonempty write queue").kind {
                WriteKind::Hello | WriteKind::DirectoryUpdate => {}
                WriteKind::Payload => {
                    let outstanding = self.outstanding.as_mut().expect("queued payload");
                    outstanding.sent = true;
                    outstanding.deadline = Instant::now() + self.limits.progress;
                }
                WriteKind::Receipt => self.incoming_credit_used = false,
                WriteKind::ObservationRequest => {
                    self.observation.as_mut().expect("queued observation").sent = true;
                }
                WriteKind::ObservationResponse => {}
                WriteKind::ArtifactRequest => {
                    let request = self
                        .artifact_request
                        .as_mut()
                        .expect("queued artifact request");
                    request.sent = true;
                    request.deadline = Instant::now() + self.limits.progress;
                }
                WriteKind::ArtifactAuthorization => {}
                WriteKind::Close => self.close_written = true,
            }
        }
        Ok(true)
    }

    pub(super) fn read_step(
        &mut self,
        input: &mut impl Read,
        import: &mut impl Inbound,
    ) -> Result<bool> {
        if self.input_eof {
            return Ok(false);
        }
        match self.reader.step(input)? {
            Input::Waiting => Ok(false),
            Input::Progress => {
                self.read_deadline
                    .get_or_insert_with(|| Instant::now() + self.limits.progress);
                Ok(true)
            }
            Input::Eof => {
                self.input_eof = true;
                Ok(true)
            }
            Input::Frame(frame) => {
                self.read_deadline = None;
                let body = self.connection.accept(*frame, self.epoch)?;
                self.handle(body, import)?;
                Ok(true)
            }
        }
    }

    fn handle(&mut self, body: FrameBody, import: &mut impl Inbound) -> Result<()> {
        if let FrameBody::Hello { directory, .. } = body {
            if matches!(self.receiver, Receiver::Guest) {
                self.attach()?;
                let store = self.attached.as_ref().expect("handshake attaches bridge");
                store.write(|tx| import.replace_directory(tx, directory.as_deref()))?;
                self.queue_hello(None)?;
            }
            self.ready = true;
            return Ok(());
        }
        let store = self.attached.as_ref().expect("handshake attaches bridge");
        match body {
            FrameBody::Send(message)
            | FrameBody::Deliver(message)
            | FrameBody::DeliverAssignment(message) => {
                ensure!(
                    !self.incoming_credit_used,
                    "sandbox bridge exceeded payload credit"
                );
                self.incoming_credit_used = true;
                let result = store.import(
                    self.receiver,
                    &self.binding,
                    &message,
                    now_epoch_i64(),
                    |tx| import.insert(tx, &message),
                );
                let result = match result {
                    Err(error)
                        if matches!(self.receiver, Receiver::Guest)
                            && ((message.payload.expects_result
                                || message.payload.assigned_result)
                                && error
                                    .downcast_ref::<QuotaExceeded>()
                                    .is_some_and(QuotaExceeded::is_history)
                                || (message.payload.result.is_some()
                                    && (error.is::<MissingReturnReservation>()
                                        || error.is::<InvalidFinal>()))
                                || error.is::<WorkerEnded>()) =>
                    {
                        Import::Rejected
                    }
                    result => result?,
                };
                if let Import::Inserted(event_id) = result {
                    import.committed(event_id);
                }
                // After queueing our close we still persist a peer's final
                // payload. Any undelivered receipt is recovered by replay.
                if self.draining.is_none() {
                    let receipt = match result {
                        Import::Rejected if matches!(self.receiver, Receiver::Guest) => {
                            FrameBody::DeclinedDelivery {
                                id: message.id,
                                digest: message.digest,
                            }
                        }
                        Import::Rejected => FrameBody::Rejected {
                            id: message.id,
                            digest: message.digest,
                        },
                        Import::Inserted(_) | Import::Replay(_) => FrameBody::Accepted {
                            id: message.id,
                            digest: message.digest,
                        },
                    };
                    let bytes = self.encode(receipt)?;
                    self.queue(WriteKind::Receipt, bytes)?;
                    if self.input_limit.is_some() && self.input_bytes >= self.limits.rotation {
                        self.begin_drain(true)?;
                    }
                }
            }
            FrameBody::Accepted { ref id, ref digest }
            | FrameBody::Rejected { ref id, ref digest }
            | FrameBody::DeclinedDelivery { ref id, ref digest } => {
                let declined = matches!(body, FrameBody::DeclinedDelivery { .. });
                ensure!(
                    self.outstanding.as_ref().is_some_and(|send| {
                        send.sent
                            && &send.id == id
                            && &send.digest == digest
                            && (!declined || send.guest_can_decline)
                    }),
                    "sandbox bridge receipt does not match the sent payload"
                );
                let now = now_epoch_i64();
                if declined {
                    store.decline_delivery(&self.binding, id, digest, now)?;
                } else if matches!(body, FrameBody::Rejected { .. }) {
                    store.reject(&self.binding, id, digest, now)?;
                } else {
                    store.acknowledge(&self.binding, id, digest, now)?;
                }
                self.outstanding = None;
            }
            FrameBody::Close => {
                match self.receiver {
                    Receiver::Host => ensure!(
                        self.draining.is_some(),
                        "sandbox bridge peer closed before host drain"
                    ),
                    Receiver::Guest => self.begin_drain(false)?,
                }
                self.remote_closed = true;
            }
            FrameBody::Observe { key } => {
                ensure!(
                    !self
                        .writes
                        .iter()
                        .any(|write| write.kind == WriteKind::ObservationResponse),
                    "sandbox bridge exceeded observation credit"
                );
                if self.draining.is_none() {
                    let (delivered, activity) =
                        store.write(|tx| import.observe(tx, key.as_ref()))?;
                    let bytes = self.encode(FrameBody::Observed {
                        key,
                        delivered,
                        activity,
                    })?;
                    self.queue(WriteKind::ObservationResponse, bytes)?;
                }
            }
            FrameBody::Observed {
                key,
                delivered,
                activity,
            } => {
                let query = self
                    .observation
                    .take()
                    .filter(|query| query.sent)
                    .ok_or_else(|| anyhow::anyhow!("unsolicited sandbox bridge observation"))?;
                let expected = query.requested.as_ref().map(|(_, key)| key);
                ensure!(
                    expected == key.as_ref(),
                    "sandbox observation does not match the outstanding query"
                );
                let requested = query
                    .requested
                    .as_ref()
                    .map(|(sequence, key)| (*sequence, key));
                store.record_bridge_observation(
                    &self.binding,
                    self.epoch,
                    requested,
                    delivered,
                    activity,
                )?;
                self.enable_observation();
            }
            FrameBody::ArtifactRequest { transfer_id } => {
                if self.draining.is_some() {
                    return Ok(());
                }
                self.check_artifact_credit()?;
                let authorized = store.authorize_artifact_request(&self.binding, &transfer_id)?;
                self.send_artifact_response(FrameBody::ArtifactAuthorization {
                    transfer_id,
                    authorized,
                })?;
            }
            FrameBody::ArtifactFetch {
                transfer_id,
                offset,
            } => {
                if self.draining.is_some() {
                    return Ok(());
                }
                self.check_artifact_credit()?;
                let chunk = store.fetch_artifact_chunk(&self.binding, &transfer_id, offset)?;
                self.send_artifact_response(FrameBody::ArtifactChunk {
                    transfer_id,
                    offset,
                    chunk,
                })?;
            }
            FrameBody::ArtifactAuthorization {
                transfer_id,
                authorized,
            } => {
                self.match_artifact_response(&transfer_id, None)?;
                let store = self.attached.as_ref().expect("handshake attaches bridge");
                store.settle_artifact_authorization(&self.binding, &transfer_id, authorized)?;
            }
            FrameBody::ArtifactChunk {
                transfer_id,
                offset,
                chunk,
            } => {
                self.match_artifact_response(&transfer_id, Some(offset))?;
                let store = self.attached.as_ref().expect("handshake attaches bridge");
                store.accept_artifact_chunk(&self.binding, &transfer_id, offset, chunk)?;
            }
            FrameBody::UpdateDirectory { directory } => {
                store.write(|tx| import.replace_directory(tx, directory.as_deref()))?;
            }
            FrameBody::Hello { .. } => unreachable!(),
        }
        Ok(())
    }

    pub(super) fn note_eof(&mut self) {
        if self.draining.is_none() {
            self.draining = Some(Instant::now() + self.limits.drain);
        }
    }
}

impl Drop for Peer<'_, '_> {
    fn drop(&mut self) {
        if matches!(self.receiver, Receiver::Host)
            && self.ready
            && let Some(store) = &self.attached
        {
            let _ =
                store.finish_bridge_observation(&self.binding, self.epoch, self.completed_rotation);
        }
    }
}
