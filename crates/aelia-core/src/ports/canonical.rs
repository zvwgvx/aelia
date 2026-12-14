#![forbid(unsafe_code)]

use aelia_domain::{CanonicalCommand, CommitError, CommitOutcome, EntityId};

/// The single canonical commitment boundary.
///
/// Implementations must commit head, journal event, idempotency record and
/// outbox jobs in one transaction, or leave all of them unchanged. A retry
/// with the same request key and fingerprint returns
/// [`CommitStatus::Duplicate`](aelia_domain::CommitStatus::Duplicate) with
/// the original sequence; the same key with a different payload is an
/// [`CommitError::IdempotencyConflict`]. Transient drafts receive no durable
/// sequence and persist no payload.
pub trait CanonicalStore {
    fn entity(&self) -> &EntityId;
    fn commit(&mut self, command: CanonicalCommand) -> Result<CommitOutcome, CommitError>;
}
