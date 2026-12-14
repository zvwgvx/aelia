use super::SqliteStore;
use aelia_core::identity::{IdentityPolicy, IdentitySnapshot, Proposal, ProposalError, Tone};
use aelia_domain::EntityId;
use rusqlite::{Connection, TransactionBehavior, params};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityCommitError {
    Unavailable,
    Rule(ProposalError),
}

impl SqliteStore {
    pub fn identity(&self) -> Result<IdentitySnapshot, IdentityCommitError> {
        read(&self.conn, &self.entity)
    }

    /// A local database mutation only; no untrusted caller receives this port.
    pub fn review_identity(
        &mut self,
        policy: &IdentityPolicy,
        proposal: Proposal,
        now: u64,
    ) -> Result<IdentitySnapshot, IdentityCommitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let current = read(&tx, &self.entity)?;
        let evidence = proposal.evidence;
        let next = policy
            .review(&current, proposal, now)
            .map_err(IdentityCommitError::Rule)?;
        if current.revision() == next.revision() {
            return Ok(current);
        }
        let evidence = i64::try_from(
            evidence.ok_or(IdentityCommitError::Rule(ProposalError::MissingEvidence))?,
        )
        .map_err(|_| IdentityCommitError::Rule(ProposalError::MissingEvidence))?;
        let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE sequence=?1 AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1))", [evidence], |row| row.get(0)).map_err(unavailable)?;
        if !exists {
            return Err(IdentityCommitError::Rule(ProposalError::MissingEvidence));
        }
        let revision = i64::try_from(next.revision()).map_err(unavailable)?;
        let tone = match next.tone() {
            Tone::Neutral => "neutral",
            Tone::Warm => "warm",
            Tone::Formal => "formal",
        };
        tx.execute(
            "INSERT INTO identity_revisions VALUES (?1,?2,?3,?4)",
            params![
                revision,
                tone,
                i64::try_from(now).map_err(unavailable)?,
                evidence
            ],
        )
        .map_err(unavailable)?;
        let sequence: i64 = tx.query_row("UPDATE canonical_head SET identity_revision=?1,sequence=sequence+1 WHERE singleton=1 RETURNING sequence", [revision], |row| row.get(0)).map_err(unavailable)?;
        let event_id = format!("{}:{sequence}", self.entity.as_str());
        tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision) SELECT ?1,?2,1,'identity.revised','core','local',state_revision,identity_revision FROM canonical_head WHERE singleton=1", params![sequence,event_id]).map_err(unavailable)?;
        tx.commit().map_err(unavailable)?;
        Ok(next)
    }
}

fn read(conn: &Connection, entity: &EntityId) -> Result<IdentitySnapshot, IdentityCommitError> {
    let (revision, tone, changed): (i64,String,Option<i64>) = conn.query_row("SELECT i.revision,i.tone,i.changed_at FROM canonical_head h JOIN identity_revisions i ON h.identity_revision=i.revision WHERE h.singleton=1", [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).map_err(unavailable)?;
    let tone = match tone.as_str() {
        "neutral" => Tone::Neutral,
        "warm" => Tone::Warm,
        "formal" => Tone::Formal,
        _ => return Err(IdentityCommitError::Unavailable),
    };
    IdentitySnapshot::from_persisted(
        entity.clone(),
        u64::try_from(revision).map_err(unavailable)?,
        tone,
        changed
            .map(u64::try_from)
            .transpose()
            .map_err(unavailable)?,
    )
    .ok_or(IdentityCommitError::Unavailable)
}

fn unavailable<E>(_error: E) -> IdentityCommitError {
    IdentityCommitError::Unavailable
}
