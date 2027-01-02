use std::collections::HashSet;
use std::io::{ErrorKind, Read, Write};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const VERSION: u32 = 8;
pub(super) const MAX_ARTIFACT_BYTES: usize = 16 * 1024 * 1024;
pub(super) const DEFAULT_MAX_BASE_BUNDLE_MIB: u32 = 64;
/// Stays below SQLite's default 1_000_000_000-byte BLOB limit (950 MiB = 996_147_200 bytes).
pub(super) const HARD_MAX_BASE_BUNDLE_MIB: u32 = 950;
pub(super) const DEFAULT_MAX_BASE_BUNDLE_BYTES: usize =
    (DEFAULT_MAX_BASE_BUNDLE_MIB as usize) * 1024 * 1024;
pub(super) const MAX_BASE_BUNDLE_BYTES: usize = (HARD_MAX_BASE_BUNDLE_MIB as usize) * 1024 * 1024;
pub(super) const MAX_TRANSFER_BYTES: usize = MAX_BASE_BUNDLE_BYTES + MAX_ARTIFACT_BYTES;
pub(super) const MAX_BASE_BUNDLE_ENV: &str = "HCOM_SANDBOX_MAX_BASE_BUNDLE_MIB";

/// Resolve the effective base bundle byte limit for a launch or snapshot.
/// Precedence: explicit profile `max_base_bundle_mib` -> `HCOM_SANDBOX_MAX_BASE_BUNDLE_MIB` -> 64 MiB.
pub(super) fn resolve_base_bundle_limit_bytes(profile_mib: Option<u32>) -> Result<usize> {
    let mib = match profile_mib {
        Some(value) => value,
        None => match std::env::var(MAX_BASE_BUNDLE_ENV) {
            Ok(raw) if !raw.trim().is_empty() => raw.trim().parse::<u32>().with_context(|| {
                format!("{MAX_BASE_BUNDLE_ENV} must be an integer between 1 and {HARD_MAX_BASE_BUNDLE_MIB}")
            })?,
            _ => DEFAULT_MAX_BASE_BUNDLE_MIB,
        },
    };
    ensure!(
        (1..=HARD_MAX_BASE_BUNDLE_MIB).contains(&mib),
        "sandbox base bundle limit must be between 1 and {HARD_MAX_BASE_BUNDLE_MIB} MiB (got {mib})"
    );
    Ok((mib as usize) * 1024 * 1024)
}
pub const MAX_ENCODED_FRAME: u32 = 256 * 1024;
pub(super) const MAX_FINAL_FRAME: usize = 64 * 1024;
pub(super) const MAX_ARTIFACT_CONTROL_FRAME: usize = 1024;
pub(super) const ARTIFACT_CHUNK_BYTES: u32 = 128 * 1024;
#[derive(Debug, thiserror::Error)]
#[error("sandbox final report exceeds size limit")]
pub(super) struct FinalFrameTooLarge;
const HEADER_LEN: u32 = 4;
pub(super) const MAX_DIRECTORY_PEERS: usize = 256;

pub(super) fn validate_transfer_id(id: &str) -> Result<()> {
    ensure!(
        id.len() == 64
            && id
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "invalid sandbox transfer ID"
    );
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Origin {
    pub worker: String,
    pub generation: String,
    pub incarnation: String,
}

impl Origin {
    pub(super) fn validate(&self) -> Result<()> {
        validate_identifier(&self.worker)?;
        validate_identifier(&self.generation)?;
        let incarnation = Uuid::try_parse(&self.incarnation)?;
        ensure!(
            !incarnation.is_nil() && incarnation.hyphenated().to_string() == self.incarnation,
            "invalid database incarnation"
        );
        Ok(())
    }
}

pub(super) fn validate_identifier(value: &str) -> Result<()> {
    ensure!(
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte)),
        "invalid sandbox identifier"
    );
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(super) struct InvalidMessageText(String);

pub(super) fn is_prohibited_message_control(c: char) -> bool {
    c.is_control() && c != '\n' && c != '\t'
}

/// Validate the text independently of the wire identity and payload digest.
/// An authenticated send can receive a terminal rejection for invalid text.
pub(super) fn validate_message_text(text: &str) -> std::result::Result<(), InvalidMessageText> {
    if text.chars().any(is_prohibited_message_control) {
        return Err(InvalidMessageText(
            "sandbox message contains prohibited control characters".into(),
        ));
    }
    crate::messages::validate_message(text).map_err(InvalidMessageText)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageId {
    pub origin: Origin,
    pub sequence: i64,
}

impl MessageId {
    fn validate(&self) -> Result<()> {
        self.origin.validate()?;
        ensure!(self.sequence > 0, "invalid message sequence");
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Intent {
    Request,
    Inform,
    Ack,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Completed,
    Failed,
    Cancelled,
}

impl Outcome {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValidationClaim {
    pub commit: String,
    pub environment: String,
    pub summary: String,
}

impl ValidationClaim {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.commit.len(), 40 | 64)
                && self
                    .commit
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()),
            "sandbox validation claim requires a full lowercase Git object ID"
        );
        validate_identifier(&self.environment)?;
        ensure!(
            self.summary.len() <= 2048,
            "sandbox validation summary exceeds size limit"
        );
        validate_message_text(&self.summary)?;
        Ok(())
    }
}

impl std::str::FromStr for ValidationClaim {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        let claim: Self = serde_json::from_str(value).map_err(|error| error.to_string())?;
        claim.validate().map_err(|error| error.to_string())?;
        Ok(claim)
    }
}

/// A worker's claim about the bytes in its fixed request slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactDescriptor {
    pub base_commit: String,
    pub result_commit: String,
    pub bytes: u32,
    pub sha256: String,
}

impl ArtifactDescriptor {
    pub(super) fn validate(&self) -> Result<()> {
        let lower_hex = |text: &str| text.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
        ensure!(
            matches!(self.base_commit.len(), 40 | 64)
                && self.base_commit.len() == self.result_commit.len()
                && self.base_commit != self.result_commit
                && lower_hex(&self.base_commit)
                && lower_hex(&self.result_commit),
            "sandbox artifact requires distinct full Git object IDs of the same format"
        );
        ensure!(
            self.sha256.len() == 64 && lower_hex(&self.sha256),
            "sandbox artifact requires a lowercase SHA-256 digest"
        );
        ensure!(
            (1..=MAX_ARTIFACT_BYTES).contains(&(self.bytes as usize)),
            "sandbox artifact size exceeds the allowed range"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferManifest {
    pub repository_id: String,
    pub base_bytes: u32,
    pub base_sha256: String,
    pub result: ArtifactDescriptor,
}

impl TransferManifest {
    pub(super) fn validate(&self) -> Result<()> {
        validate_identifier(&self.repository_id)?;
        ensure!(
            (1..=MAX_BASE_BUNDLE_BYTES).contains(&(self.base_bytes as usize)),
            "invalid transfer base size"
        );
        validate_transfer_id(&self.base_sha256).context("invalid transfer base digest")?;
        self.result.validate()
    }

    pub(super) fn total(&self) -> u32 {
        self.base_bytes + self.result.bytes
    }

    pub(super) fn chunk_len(&self, offset: u32) -> u32 {
        let end = if offset < self.base_bytes {
            self.base_bytes
        } else {
            self.total()
        };
        end.saturating_sub(offset).min(ARTIFACT_CHUNK_BYTES)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferChunk {
    pub manifest: TransferManifest,
    pub data: String,
}

impl std::str::FromStr for ArtifactDescriptor {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        let descriptor: Self = serde_json::from_str(value).map_err(|error| error.to_string())?;
        descriptor.validate().map_err(|error| error.to_string())?;
        Ok(descriptor)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePayload {
    pub target: String,
    // Preserve the digest of retained messages written before this field was added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_generation: Option<String>,
    /// Host-authored messages carry the sender's opaque directory generation
    /// for reply correlation. Guest senders use their bound origin generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_routing_generation: Option<String>,
    /// Opaque host-issued conversation id for granted scoped threads. Only
    /// the host sets it, inside the grant transaction, before digesting; the
    /// canonical form omits it otherwise so retained digests stay stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<String>,
    /// Broadcast frames require matching builds. Directed payload digests remain stable.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub broadcast: bool,
    pub thread: Option<String>,
    pub reply_to: Option<MessageId>,
    pub intent: Intent,
    pub text: String,
    /// The host prepaid a result slot when it queued this assignment.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub assigned_result: bool,
    /// A guest requester prepaid private inbox space for a peer's final.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub expects_result: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Outcome>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub validation: Vec<ValidationClaim>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<ArtifactDescriptor>,
}

impl MessagePayload {
    pub(super) fn can_assign_result(&self) -> bool {
        self.intent == Intent::Request
            && self.thread.is_some()
            && self.sender_routing_generation.is_some()
            && self.target_generation.is_some()
            && self.result.is_none()
            && !self.broadcast
            && !self.target.is_empty()
    }

    pub(super) fn addresses(&self, target: &Origin) -> bool {
        if self.broadcast {
            self.target.is_empty() && self.target_generation.is_none()
        } else {
            self.target == target.worker
                && self
                    .target_generation
                    .as_ref()
                    .is_none_or(|generation| generation == &target.generation)
        }
    }

    /// A guest-authored thread expansion request: scoped to a conversation,
    /// naming no target and no generation at all. The single predicate for
    /// frame and inbox paths, so the shape cannot drift between them.
    pub(super) fn is_thread_expansion(&self) -> bool {
        self.conversation.as_ref().is_some_and(|_| {
            self.target.is_empty()
                && self.target_generation.is_none()
                && self.sender_routing_generation.is_none()
        })
    }

    /// A host-authored grant delivery: fully addressed with host routing.
    /// Only this form can create destination evidence.
    pub(super) fn is_conversation_delivery(&self) -> bool {
        self.conversation.as_ref().is_some_and(|_| {
            !self.target.is_empty()
                && self.target_generation.is_some()
                && self.sender_routing_generation.is_some()
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Message {
    pub id: MessageId,
    pub payload: MessagePayload,
    pub digest: [u8; 32],
}

impl Message {
    pub fn new(id: MessageId, payload: MessagePayload) -> Result<Self> {
        let digest = digest_payload(&payload)?;
        let message = Self {
            id,
            payload,
            digest,
        };
        message.validate()?;
        Ok(message)
    }

    pub(super) fn validate(&self) -> Result<()> {
        self.id.validate()?;
        if let Some(artifact) = &self.payload.artifact {
            ensure!(
                self.payload.result == Some(Outcome::Completed),
                "sandbox artifact descriptors require a completed final report"
            );
            artifact.validate()?;
        }
        if !self.payload.validation.is_empty() {
            ensure!(
                self.payload.result.is_some() && self.payload.validation.len() <= 8,
                "sandbox validation claims require a final report and are limited to eight"
            );
            for claim in &self.payload.validation {
                claim.validate()?;
            }
        }
        if self.payload.assigned_result {
            ensure!(
                self.payload.can_assign_result(),
                "sandbox result assignment must be a directed, threaded host request"
            );
        }
        if self.payload.expects_result {
            ensure!(
                self.payload.intent == Intent::Request
                    && self.payload.thread.is_some()
                    && self.payload.target_generation.is_some()
                    && self.payload.sender_routing_generation.is_none()
                    && self.payload.conversation.is_none()
                    && self.payload.result.is_none()
                    && !self.payload.broadcast
                    && !self.payload.assigned_result,
                "sandbox peer assignment requires a directed guest request"
            );
        }
        if self.payload.result.is_some() {
            ensure!(
                self.payload.intent == Intent::Inform
                    && self.payload.reply_to.is_some()
                    && self.payload.thread.is_some()
                    && self.payload.target_generation.is_some()
                    && !self.payload.broadcast
                    && self.payload.conversation.is_none()
                    && self.payload.sender_routing_generation.is_none(),
                "sandbox final report requires an inform with a directed request reply and thread"
            );
        }
        if let Some(reply) = &self.payload.reply_to {
            reply.validate()?;
        }
        if self.payload.broadcast {
            ensure!(
                self.payload.target.is_empty(),
                "sandbox broadcast cannot specify a target"
            );
            ensure!(
                self.payload.target_generation.is_none(),
                "sandbox broadcast cannot specify a target generation"
            );
            ensure!(
                self.payload.conversation.is_none(),
                "sandbox broadcast cannot specify a conversation"
            );
            ensure!(
                self.payload.thread.is_none(),
                "sandbox broadcast cannot specify a thread"
            );
            ensure!(
                self.payload.reply_to.is_none(),
                "sandbox broadcast cannot specify a reply target"
            );
        } else if let Some(conversation) = &self.payload.conversation {
            // A scoped payload takes exactly one of two strict forms, so a
            // frame can never blur grant delivery and expansion dispatch:
            // host grant delivery is fully addressed with host routing,
            // while a guest thread expansion request names no target and no
            // generation at all. Both always carry the thread label, and
            // neither carries a reply: replies belong to directed messages
            // whose parent they can name.
            validate_identifier(conversation)?;
            ensure!(
                self.payload.thread.is_some(),
                "sandbox conversation requires a thread"
            );
            ensure!(
                self.payload.reply_to.is_none() && self.payload.intent != Intent::Ack,
                "sandbox conversation payloads cannot carry replies"
            );
            let addressed = self.payload.is_conversation_delivery();
            let expansion = self.payload.is_thread_expansion();
            ensure!(
                addressed || expansion,
                "sandbox conversation payload mixes scoped forms"
            );
            if let Some(generation) = &self.payload.target_generation {
                validate_identifier(generation)?;
            }
            if !self.payload.target.is_empty() {
                validate_identifier(&self.payload.target)?;
            }
        } else {
            validate_identifier(&self.payload.target)?;
            if let Some(generation) = &self.payload.target_generation {
                validate_identifier(generation)?;
            }
        }
        if let Some(generation) = &self.payload.sender_routing_generation {
            validate_identifier(generation)?;
        }
        if let Some(thread) = &self.payload.thread {
            validate_identifier(thread)?;
        }
        ensure!(
            self.digest == digest_payload(&self.payload)?,
            "sandbox payload digest mismatch"
        );
        Ok(())
    }
}

fn digest_payload(payload: &MessagePayload) -> Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(payload)?).into())
}

/// The controller chooses this binding independently of data supplied by the guest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub team: String,
    pub sandbox: String,
    pub worker: Origin,
}

impl Binding {
    pub(super) fn validate(&self) -> Result<()> {
        validate_identifier(&self.team)?;
        validate_identifier(&self.sandbox)?;
        self.worker.validate()
    }
}

/// Only the routing fields a guest needs. Host and sandbox internals stay host-side.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeamPeer {
    pub name: String,
    pub alias: Option<String>,
    pub generation: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationKey {
    pub id: MessageId,
    pub digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Activity {
    Active,
    Listening,
    Blocked,
    Inactive,
    Stopped,
    Launching,
    Error,
}

#[cfg(unix)]
impl Activity {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Listening => "listening",
            Self::Blocked => "blocked",
            Self::Inactive => "inactive",
            Self::Stopped => "stopped",
            Self::Launching => "launching",
            Self::Error => "error",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "body",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum FrameBody {
    /// Peers agree on one frame limit, including the length prefix.
    Hello {
        max_frame_bytes: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        directory: Option<Vec<TeamPeer>>,
    },
    /// Host pushes an updated sandbox team directory to a connected guest.
    UpdateDirectory {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        directory: Option<Vec<TeamPeer>>,
    },
    Send(Message),
    Deliver(Message),
    DeliverAssignment(Message),
    Accepted {
        id: MessageId,
        digest: [u8; 32],
    },
    /// The host permanently declined this guest message.
    Rejected {
        id: MessageId,
        digest: [u8; 32],
    },
    /// A guest permanently declined an assignment or the reserved return of a final.
    DeclinedDelivery {
        id: MessageId,
        digest: [u8; 32],
    },
    Observe {
        key: Option<ObservationKey>,
    },
    Observed {
        key: Option<ObservationKey>,
        delivered: bool,
        activity: Option<Activity>,
    },
    ArtifactRequest {
        transfer_id: String,
    },
    ArtifactAuthorization {
        transfer_id: String,
        authorized: bool,
    },
    ArtifactFetch {
        transfer_id: String,
        offset: u32,
    },
    ArtifactChunk {
        transfer_id: String,
        offset: u32,
        chunk: Option<TransferChunk>,
    },
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub version: u32,
    pub epoch: i64,
    pub binding: Binding,
    pub body: FrameBody,
}

impl Frame {
    fn check_size(&self, body_bytes: usize) -> Result<()> {
        if let FrameBody::Send(message) | FrameBody::Deliver(message) = &self.body
            && message.payload.result.is_some()
        {
            ensure!(
                body_bytes + HEADER_LEN as usize <= MAX_FINAL_FRAME,
                FinalFrameTooLarge
            );
        }
        if matches!(
            self.body,
            FrameBody::ArtifactRequest { .. }
                | FrameBody::ArtifactAuthorization { .. }
                | FrameBody::ArtifactFetch { .. }
        ) {
            ensure!(
                body_bytes + HEADER_LEN as usize <= MAX_ARTIFACT_CONTROL_FRAME,
                "sandbox artifact control frame exceeds its size limit"
            );
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.version == VERSION,
            "unsupported sandbox protocol version"
        );
        ensure!(self.epoch > 0, "invalid sandbox connection epoch");
        self.binding.validate()?;
        match &self.body {
            FrameBody::Send(message) => {
                ensure!(
                    message.id.origin == self.binding.worker,
                    "sandbox sender mismatch"
                );
                ensure!(
                    message.payload.sender_routing_generation.is_none(),
                    "guest cannot set a sandbox sender routing generation"
                );
                // Guests may carry a conversation id only as a thread
                // expansion request, never as an addressed grant claim.
                ensure!(
                    !message.payload.conversation.is_some()
                        || message.payload.is_thread_expansion(),
                    "guest thread expansion requests carry no target or generation"
                );
                message.validate()
            }
            FrameBody::Deliver(message) => {
                ensure!(
                    !message.payload.expects_result,
                    "sandbox peer assignment requires host confirmation"
                );
                // A scoped expansion request is forwarded verbatim to each
                // grant-holding destination; its grant check happens in the
                // destination inbox, not the frame.
                ensure!(
                    message.payload.is_thread_expansion()
                        || message.payload.addresses(&self.binding.worker),
                    "sandbox delivery target mismatch"
                );
                message.validate()
            }
            FrameBody::DeliverAssignment(message) => {
                ensure!(
                    message.payload.expects_result
                        && message.payload.addresses(&self.binding.worker)
                        && message.id.origin.worker != self.binding.worker.worker,
                    "sandbox peer assignment does not match its destination"
                );
                message.validate()
            }
            FrameBody::Accepted { id, .. } | FrameBody::DeclinedDelivery { id, .. } => {
                id.validate()
            }
            FrameBody::Observe { key } | FrameBody::Observed { key, .. } => {
                if let Some(key) = key {
                    key.id.validate()?;
                }
                ensure!(
                    key.is_some()
                        || !matches!(
                            self.body,
                            FrameBody::Observed {
                                delivered: true,
                                ..
                            }
                        ),
                    "sandbox delivery observation requires a message"
                );
                Ok(())
            }
            FrameBody::Rejected { id, .. } => {
                ensure!(
                    id.origin == self.binding.worker,
                    "sandbox rejection sender mismatch"
                );
                id.validate()
            }
            FrameBody::ArtifactRequest { transfer_id }
            | FrameBody::ArtifactAuthorization { transfer_id, .. } => {
                validate_transfer_id(transfer_id)
            }
            FrameBody::ArtifactFetch {
                transfer_id,
                offset,
            }
            | FrameBody::ArtifactChunk {
                transfer_id,
                offset,
                chunk: None,
            } => {
                validate_transfer_id(transfer_id)?;
                ensure!(
                    (*offset as usize) < MAX_TRANSFER_BYTES,
                    "invalid artifact offset"
                );
                Ok(())
            }
            FrameBody::ArtifactChunk {
                transfer_id,
                offset,
                chunk: Some(chunk),
            } => {
                validate_transfer_id(transfer_id)?;
                chunk.manifest.validate()?;
                let size = chunk.manifest.chunk_len(*offset) as usize;
                ensure!(
                    size > 0 && chunk.data.len() == size.div_ceil(3) * 4,
                    "invalid artifact chunk length"
                );
                Ok(())
            }
            FrameBody::Hello {
                max_frame_bytes,
                directory,
            } => {
                ensure!(
                    *max_frame_bytes == MAX_ENCODED_FRAME,
                    "incompatible sandbox frame limit"
                );
                validate_directory(&self.binding, directory.as_deref())
            }
            FrameBody::UpdateDirectory { directory } => {
                validate_directory(&self.binding, directory.as_deref())
            }
            FrameBody::Close => Ok(()),
        }
    }
}

fn validate_directory(binding: &Binding, directory: Option<&[TeamPeer]>) -> Result<()> {
    if let Some(peers) = directory {
        ensure!(
            peers.len() <= MAX_DIRECTORY_PEERS,
            "sandbox directory exceeds peer limit"
        );
        let mut names = HashSet::new();
        for peer in peers {
            validate_identifier(&peer.name)?;
            validate_identifier(&peer.generation)?;
            if let Some(alias) = &peer.alias {
                ensure!(
                    alias.len() <= 24 && crate::identity::is_valid_base_name(alias),
                    "invalid sandbox directory alias"
                );
            }
            ensure!(
                peer.name != binding.worker.worker && names.insert(&peer.name),
                "sandbox directory contains a self or duplicate target"
            );
        }
    }
    Ok(())
}

fn encode(frame: &Frame) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(frame)?;
    ensure!(
        bytes.len() <= (MAX_ENCODED_FRAME - HEADER_LEN) as usize,
        "sandbox frame exceeds size limit"
    );
    frame.check_size(bytes.len())?;
    Ok(bytes)
}

pub fn write_frame(writer: &mut impl Write, frame: &Frame) -> Result<()> {
    frame.validate()?;
    let bytes = encode(frame)?;
    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(&bytes)?;
    Ok(())
}

pub(super) fn frame_length(header: [u8; HEADER_LEN as usize]) -> Result<usize> {
    let len = u32::from_be_bytes(header);
    ensure!(
        (1..=MAX_ENCODED_FRAME - HEADER_LEN).contains(&len),
        "invalid sandbox frame length"
    );
    Ok(len as usize)
}

pub(super) fn decode_frame(bytes: &[u8]) -> Result<Frame> {
    let frame: Frame = serde_json::from_slice(bytes)?;
    frame.check_size(bytes.len())?;
    frame.validate()?;
    Ok(frame)
}

fn read_frame(reader: &mut impl Read) -> Result<Option<Frame>> {
    let mut header = [0; HEADER_LEN as usize];
    loop {
        match reader.read(&mut header[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    reader.read_exact(&mut header[1..])?;
    let mut bytes = vec![0; frame_length(header)?];
    reader.read_exact(&mut bytes)?;
    Ok(Some(decode_frame(&bytes)?))
}

#[derive(Clone, Copy)]
pub enum Receiver {
    Host,
    Guest,
}

pub struct Connection {
    binding: Binding,
    epoch: i64,
    receiver: Receiver,
    ready: bool,
    closed: bool,
}

impl Connection {
    pub fn new(binding: Binding, epoch: i64, receiver: Receiver) -> Result<Self> {
        binding.validate()?;
        ensure!(epoch > 0, "invalid sandbox connection epoch");
        Ok(Self {
            binding,
            epoch,
            receiver,
            ready: false,
            closed: false,
        })
    }

    /// The caller supplies the currently owned epoch for every frame. Use a
    /// blocking reader. An interrupted syscall is retried; any other error
    /// closes the stream so a partially consumed frame cannot be retried.
    pub fn receive(
        &mut self,
        reader: &mut impl Read,
        current_epoch: i64,
    ) -> Result<Option<FrameBody>> {
        let result = self.receive_inner(reader, current_epoch);
        if !matches!(&result, Ok(Some(_))) {
            self.closed = true;
        }
        result
    }

    fn receive_inner(
        &mut self,
        reader: &mut impl Read,
        current_epoch: i64,
    ) -> Result<Option<FrameBody>> {
        self.check_current(current_epoch)?;
        let Some(frame) = read_frame(reader)? else {
            return Ok(None);
        };
        Ok(Some(self.accept(frame, current_epoch)?))
    }

    fn check_current(&self, current_epoch: i64) -> Result<()> {
        ensure!(!self.closed, "sandbox connection is closed");
        ensure!(
            current_epoch == self.epoch,
            "stale sandbox connection epoch"
        );
        Ok(())
    }

    pub(super) fn accept(&mut self, frame: Frame, current_epoch: i64) -> Result<FrameBody> {
        let result = self.accept_inner(frame, current_epoch);
        if result.is_err() {
            self.closed = true;
        }
        result
    }

    fn accept_inner(&mut self, frame: Frame, current_epoch: i64) -> Result<FrameBody> {
        self.check_current(current_epoch)?;
        ensure!(frame.epoch == self.epoch, "sandbox frame epoch mismatch");
        ensure!(
            frame.binding == self.binding,
            "sandbox connection binding mismatch"
        );
        ensure!(
            matches!(frame.body, FrameBody::Hello { .. }) != self.ready,
            "sandbox handshake out of order"
        );
        match (&self.receiver, &frame.body) {
            (Receiver::Host, FrameBody::Rejected { .. }) => {
                anyhow::bail!("guest cannot reject a sandbox send");
            }
            (
                Receiver::Host,
                FrameBody::Hello {
                    directory: Some(_), ..
                }
                | FrameBody::UpdateDirectory { .. },
            ) => {
                anyhow::bail!("guest cannot publish a sandbox team directory");
            }
            (
                Receiver::Host,
                FrameBody::Deliver(_)
                | FrameBody::DeliverAssignment(_)
                | FrameBody::Observe { .. }
                | FrameBody::ArtifactAuthorization { .. }
                | FrameBody::ArtifactChunk { .. },
            )
            | (
                Receiver::Guest,
                FrameBody::Send(_)
                | FrameBody::DeclinedDelivery { .. }
                | FrameBody::Observed { .. }
                | FrameBody::ArtifactRequest { .. }
                | FrameBody::ArtifactFetch { .. },
            ) => {
                anyhow::bail!("sandbox frame direction mismatch");
            }
            (_, FrameBody::Hello { .. }) => self.ready = true,
            (_, FrameBody::Close) => self.closed = true,
            _ => {}
        }
        Ok(frame.body)
    }
}

/// Size the longest message envelope, including the maximum decimal epoch
/// width. This sizing frame is never sent or checked against a live epoch.
pub(super) fn validate_message_size(
    receiver: Receiver,
    binding: &Binding,
    message: &Message,
) -> Result<i64> {
    let frame = Frame {
        version: VERSION,
        epoch: i64::MAX,
        binding: binding.clone(),
        body: match receiver {
            Receiver::Host => FrameBody::Send(message.clone()),
            Receiver::Guest if message.payload.expects_result => {
                FrameBody::DeliverAssignment(message.clone())
            }
            Receiver::Guest => FrameBody::Deliver(message.clone()),
        },
    };
    frame.validate()?;
    Ok(encode(&frame)?.len() as i64 + i64::from(HEADER_LEN))
}

#[cfg(test)]
mod tests;
