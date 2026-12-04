//! Optional OpenShell transport and durable state.

pub mod admission;
#[cfg(unix)]
pub(crate) mod artifact_export;
#[cfg(unix)]
mod artifact_git;
#[cfg(unix)]
mod artifact_requests;
#[cfg(unix)]
mod artifact_stage;
#[cfg(unix)]
pub mod bridge;
pub mod controller;
pub(crate) mod conversation;
pub mod directory;
pub(crate) mod guest_send;
pub(crate) mod guest_tool;
pub(crate) mod launch_profile;
pub(crate) mod lifecycle;
pub(crate) mod observation;
pub mod openshell;
pub(crate) mod outgoing;
pub mod protocol;
pub(crate) mod receipts;
mod results;
pub(crate) use results::{ArtifactPolicy, ReportState, ReportWait};
#[cfg(unix)]
pub mod source_snapshot;
pub mod store;

#[cfg(target_os = "linux")]
pub(crate) mod guest_launch;
#[cfg(target_os = "linux")]
pub(crate) mod provision;
