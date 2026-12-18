use crate::storage::SqliteStore;
use aelia_core::identity::{IdentityPolicy, IdentitySnapshot, Proposal, ProposalError, Tone};
use aelia_domain::{
    EntityId, FieldClass, IdentityProjection, PersonaField, PersonaReview, PersonaRevisionProposal,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityCommitError {
    Unavailable,
    Rule(ProposalError),
}

impl SqliteStore {
    pub fn identity(&self) -> Result<IdentitySnapshot, IdentityCommitError> {
        read(&self.conn, &self.entity)
    }

    pub fn identity_projection(&self) -> Result<IdentityProjection, IdentityCommitError> {
        read_projection(&self.conn, &self.entity)
    }

    pub fn review_persona_field(
        &mut self,
        proposal: PersonaRevisionProposal,
        now_ms: u64,
    ) -> Result<PersonaReview, IdentityCommitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let current = read(&tx, &self.entity)?;
        if current.revision() != proposal.base_revision {
            return Err(IdentityCommitError::Rule(ProposalError::StaleRevision));
        }
        let (limit, window, changes) = match aelia_core::identity::field_class(proposal.field) {
            FieldClass::Immutable => {
                return Err(IdentityCommitError::Rule(ProposalError::ImmutableField));
            }
            FieldClass::Protected => return Ok(PersonaReview::PendingReview),
            FieldClass::Mutable {
                max_bytes,
                window_ms,
                max_changes,
            } => (max_bytes, window_ms, max_changes),
        };
        if proposal.value.len() > limit
            || !aelia_core::identity::valid_field_value(proposal.field, &proposal.value)
        {
            return Err(IdentityCommitError::Rule(ProposalError::InvalidField));
        }
        let field = proposal.field.key();
        let previous = tx
            .query_row(
                "SELECT value FROM persona_fields WHERE field=?1",
                [field],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(unavailable)?;
        if previous.as_deref() == Some(proposal.value.as_str()) {
            return Ok(PersonaReview::Unchanged);
        }
        let now = signed(now_ms)?;
        let recent: i64 = tx
            .query_row(
                "SELECT count(*) FROM persona_field_changes WHERE field=?1 AND observed_at_ms>?2",
                params![field, signed(now_ms.saturating_sub(window))?],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        let backwards: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM persona_field_changes WHERE observed_at_ms>?1)",
                [now],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        if backwards || recent >= i64::from(changes) {
            return Err(IdentityCommitError::Rule(ProposalError::BudgetExceeded));
        }
        let evidence = signed(
            proposal
                .evidence
                .ok_or(IdentityCommitError::Rule(ProposalError::MissingEvidence))?,
        )?;
        let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE sequence=?1 AND visibility='local' AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1))", [evidence], |row| row.get(0)).map_err(unavailable)?;
        if !exists {
            return Err(IdentityCommitError::Rule(ProposalError::MissingEvidence));
        }
        let revision = write_field(
            &tx,
            &current,
            field,
            Some(&proposal.value),
            now_ms,
            Some(evidence),
            None,
        )?;
        tx.commit().map_err(unavailable)?;
        Ok(PersonaReview::Applied { revision })
    }

    pub fn rollback_persona_field(
        &mut self,
        field: PersonaField,
        expected: u64,
        target: u64,
        now_ms: u64,
    ) -> Result<u64, IdentityCommitError> {
        if target == 0
            || target >= expected
            || !matches!(
                aelia_core::identity::field_class(field),
                FieldClass::Mutable { .. }
            )
        {
            return Err(IdentityCommitError::Rule(ProposalError::InvalidField));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let current = read(&tx, &self.entity)?;
        if current.revision() != expected {
            return Err(IdentityCommitError::Rule(ProposalError::StaleRevision));
        }
        let target = signed(target)?;
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM identity_revisions WHERE revision=?1)",
                [target],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        if !exists {
            return Err(IdentityCommitError::Rule(ProposalError::InvalidField));
        }
        let value = tx.query_row("SELECT value FROM persona_field_changes WHERE field=?1 AND identity_revision<=?2 ORDER BY identity_revision DESC LIMIT 1", params![field.key(),target], |row| row.get::<_,Option<String>>(0)).optional().map_err(unavailable)?.flatten();
        let backwards: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM persona_field_changes WHERE observed_at_ms>?1)",
                [signed(now_ms)?],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        if backwards {
            return Err(IdentityCommitError::Rule(ProposalError::Cooldown));
        }
        let revision = write_field(
            &tx,
            &current,
            field.key(),
            value.as_deref(),
            now_ms,
            None,
            Some(target),
        )?;
        tx.commit().map_err(unavailable)?;
        Ok(revision)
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

fn tone_name(tone: Tone) -> &'static str {
    match tone {
        Tone::Neutral => "neutral",
        Tone::Warm => "warm",
        Tone::Formal => "formal",
    }
}

fn signed(value: u64) -> Result<i64, IdentityCommitError> {
    i64::try_from(value).map_err(unavailable)
}

fn write_field(
    tx: &Connection,
    current: &IdentitySnapshot,
    field: &str,
    value: Option<&str>,
    now_ms: u64,
    evidence: Option<i64>,
    rollback_to: Option<i64>,
) -> Result<u64, IdentityCommitError> {
    let revision = current
        .revision()
        .checked_add(1)
        .ok_or(IdentityCommitError::Rule(ProposalError::RevisionExhausted))?;
    let rev = signed(revision)?;
    let prior_seconds: Option<i64> = tx
        .query_row(
            "SELECT changed_at FROM identity_revisions WHERE revision=?1",
            [signed(current.revision())?],
            |r| r.get(0),
        )
        .map_err(unavailable)?;
    let now_seconds = signed(now_ms / 1_000)?.max(prior_seconds.unwrap_or(0));
    let kind = if rollback_to.is_some() {
        "identity.field_rolled_back"
    } else {
        "identity.field_revised"
    };
    tx.execute(
        "UPDATE canonical_head SET identity_revision=?1 WHERE singleton=1",
        [rev],
    )
    .map_err(unavailable)?;
    let event =
        crate::storage::perception::participation::append_event(tx, current.entity(), kind, None)
            .map_err(unavailable)?;
    tx.execute(
        "INSERT INTO identity_revisions VALUES(?1,?2,?3,?4)",
        params![
            rev,
            tone_name(current.tone()),
            now_seconds,
            evidence.unwrap_or(signed(event)?)
        ],
    )
    .map_err(unavailable)?;
    tx.execute(
        "INSERT INTO persona_field_changes VALUES(?1,?2,?3,?4,?5,?6)",
        params![rev, field, value, signed(now_ms)?, evidence, rollback_to],
    )
    .map_err(unavailable)?;
    if let Some(value) = value {
        tx.execute("INSERT INTO persona_fields VALUES(?1,?2,?3) ON CONFLICT(field) DO UPDATE SET value=excluded.value,identity_revision=excluded.identity_revision",params![field,value,rev]).map_err(unavailable)?;
    } else {
        tx.execute("DELETE FROM persona_fields WHERE field=?1", [field])
            .map_err(unavailable)?;
    }
    Ok(revision)
}

pub(in crate::storage) fn read_projection(
    conn: &Connection,
    entity: &EntityId,
) -> Result<IdentityProjection, IdentityCommitError> {
    let identity = read(conn, entity)?;
    let current = signed(identity.revision())?;
    let mut statement = conn
        .prepare_cached(
            "WITH latest AS (
                SELECT field, max(identity_revision) AS revision
                FROM persona_field_changes GROUP BY field
             )
             SELECT c.field,c.value,c.identity_revision,p.value,p.identity_revision
             FROM latest l JOIN persona_field_changes c ON c.identity_revision=l.revision
             LEFT JOIN persona_fields p ON p.field=c.field
             UNION ALL
             SELECT p.field,NULL,NULL,p.value,p.identity_revision FROM persona_fields p
             WHERE NOT EXISTS(SELECT 1 FROM latest l WHERE l.field=p.field)
             ORDER BY 1",
        )
        .map_err(unavailable)?;
    let mut rows = statement.query([]).map_err(unavailable)?;
    let mut fields = Vec::new();
    while let Some(row) = rows.next().map_err(unavailable)? {
        let name: String = row.get(0).map_err(unavailable)?;
        let expected: Option<String> = row.get(1).map_err(unavailable)?;
        let revision: i64 = row.get(2).map_err(unavailable)?;
        let value: Option<String> = row.get(3).map_err(unavailable)?;
        let projected: Option<i64> = row.get(4).map_err(unavailable)?;
        let field = match name.as_str() {
            "focus_interest" => PersonaField::FocusInterest,
            "reply_style" => PersonaField::ReplyStyle,
            "quiet_preference" => PersonaField::QuietPreference,
            _ => return Err(IdentityCommitError::Unavailable),
        };
        let FieldClass::Mutable { max_bytes, .. } = aelia_core::identity::field_class(field) else {
            return Err(IdentityCommitError::Unavailable);
        };
        if !(2..=current).contains(&revision)
            || expected != value
            || projected != expected.as_ref().map(|_| revision)
            || value.as_ref().is_some_and(|value| {
                value.len() > max_bytes || !aelia_core::identity::valid_field_value(field, value)
            })
        {
            return Err(IdentityCommitError::Unavailable);
        }
        if let Some(value) = value {
            fields.push((name, value));
        }
    }
    Ok(IdentityProjection {
        entity: entity.clone(),
        revision: identity.revision(),
        tone: tone_name(identity.tone()).into(),
        fields,
    })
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
