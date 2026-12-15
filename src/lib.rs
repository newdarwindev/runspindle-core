//! Process-local contract models, plus an opt-in bounded Temporal development runtime.
//!
//! Caller-supplied observations and digests are compared, not authenticated.
//! See `specs/contracts.md` for the trust boundary and remaining gaps.

#![forbid(unsafe_code)]

pub mod artifact;
#[cfg(feature = "delivery-runtime")]
pub mod delivery_runtime;
#[cfg(feature = "artifact-store")]
pub mod durable;
pub mod identity;
#[cfg(feature = "delivery-runtime")]
pub mod outbox;

#[cfg(feature = "temporal-runtime")]
pub mod runtime;

#[cfg(feature = "host-runtime")]
pub mod integration;

#[derive(Debug, PartialEq, Eq)]
pub enum ReadinessError {
    NotImplemented,
}

/// Production/native activation and external operational effects remain unavailable.
pub fn activate() -> Result<(), ReadinessError> {
    Err(ReadinessError::NotImplemented)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unimplemented_activation_fails_closed() {
        assert_eq!(activate(), Err(ReadinessError::NotImplemented));
    }
}

#[cfg(feature = "verified-authority")]
pub mod authority;
#[cfg(feature = "runtime-envelope")]
pub mod envelope;

#[cfg(feature = "verified-authority")]
pub mod authenticated;

#[cfg(feature = "authenticated-artifacts")]
pub mod authenticated_artifacts;

#[cfg(feature = "candidate-approval")]
pub mod candidate_approval;

#[cfg(feature = "verified-authority")]
pub mod scoped_authenticated;
#[cfg(feature = "verified-authority")]
pub mod scoped_authority;

#[cfg(feature = "verified-authority")]
pub mod intent;

#[cfg(feature = "verified-authority")]
pub mod intent_runtime;

#[cfg(feature = "delivery-runtime")]
pub mod tether_wire;

#[cfg(all(feature = "authenticated-artifacts", feature = "delivery-runtime"))]
pub mod authenticated_delivery;

#[cfg(feature = "artifact-store")]
pub mod browser_effect_wire;

#[cfg(feature = "artifact-store")]
pub mod browser_effect_registry;

#[cfg(feature = "artifact-store")]
pub mod browser_runtime;

#[cfg(feature = "artifact-store")]
mod browser_fixture_peer;

#[cfg(feature = "artifact-store")]
mod browser_chromium_fixture;

#[cfg(all(feature = "browser-child-peer", target_os = "linux"))]
pub mod browser_child_peer;

#[cfg(feature = "artifact-store")]
pub mod browser_control;
