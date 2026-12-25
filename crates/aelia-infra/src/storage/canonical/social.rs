use crate::storage::{
    SqliteStore,
    perception::ingress::{db_error, signed},
};
use aelia_core::state::social::{
    InteractionEvidence, RELATIONSHIP_WINDOW, RelationshipView, SocialObservation,
};
use aelia_domain::{ActorId, CommitError, ConversationScope, valid_perception_id};
use rusqlite::{Connection, OptionalExtension, params};

pub(in crate::storage) fn encode_scope(scope: &ConversationScope) -> Result<String, CommitError> {
    if !scope.is_valid() {
        return Err(CommitError::InvalidInput);
    }
    serde_json::to_string(scope).map_err(|_| CommitError::InvalidInput)
}

pub(in crate::storage) fn scope_event(
    conn: &Connection,
    sequence: u64,
    scope: &ConversationScope,
) -> Result<(), CommitError> {
    let updated = conn.execute(
        "UPDATE events SET visibility='private',conversation_platform=?1,conversation_account=?2,
         conversation_kind=?3,conversation_id=?4,conversation_thread=?5 WHERE sequence=?6",
        params![scope.platform.as_str(), scope.account, scope.kind.as_str(), scope.conversation,
            scope.thread, signed(sequence)?],
    ).map_err(db_error)?;
    if updated != 1 {
        return Err(CommitError::Unavailable);
    }
    Ok(())
}

pub(in crate::storage) fn record(
    conn: &Connection,
    sequence: u64,
    observation: &SocialObservation<'_>,
    reciprocal: Option<u64>,
) -> Result<(), CommitError> {
    let scope = encode_scope(observation.scope())?;
    let actor = observation.actor().as_str();
    let reciprocal = reciprocal.map(signed).transpose()?;
    conn.execute(
        "INSERT INTO social_interactions(event_sequence,scope_json,actor_id,addressed_entity,observed_at_ms,reciprocal_sequence)
         VALUES(?1,?2,?3,?4,?5,(SELECT ?6 WHERE NOT EXISTS(SELECT 1 FROM social_interactions
             WHERE scope_json=?2 AND actor_id=?3 AND reciprocal_sequence=?6)))",
        params![signed(sequence)?, scope, actor, observation.addressed_entity(), signed(observation.observed_at_ms())?, reciprocal],
    ).map_err(db_error)?;
    Ok(())
}

pub(in crate::storage) fn local_scope(
    conn: &Connection,
    decision: &str,
) -> Result<Option<ConversationScope>, CommitError> {
    let scope = conn
        .query_row(
            "SELECT local_scope_json FROM participation WHERE decision_id=?1",
            [decision],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(db_error)?
        .flatten();
    scope
        .map(|value| serde_json::from_str(&value).map_err(|_| CommitError::Unavailable))
        .transpose()
}

pub(in crate::storage) fn message_unchanged(
    conn: &Connection,
    scope: &ConversationScope,
    message_id: &str,
    after_sequence: i64,
) -> Result<bool, CommitError> {
    conn.prepare_cached(
        "SELECT NOT EXISTS(SELECT 1 FROM participation p JOIN events e ON e.sequence=p.event_sequence
         WHERE json_extract(p.message_json,'$.message_id')=?1 AND p.event_sequence>?2
           AND json_extract(p.message_json,'$.operation') IN ('Edit','Delete')
           AND e.conversation_platform=?3 AND e.conversation_account=?4 AND e.conversation_kind=?5
           AND e.conversation_id=?6 AND e.conversation_thread IS ?7)",
    )
    .map_err(db_error)?
    .query_row(params![message_id, after_sequence, scope.platform.as_str(), scope.account,
        scope.kind.as_str(), scope.conversation, scope.thread], |row| row.get(0))
    .map_err(db_error)
}

fn number(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<u64> {
    u64::try_from(row.get::<_, i64>(index)?).map_err(|_| rusqlite::Error::InvalidQuery)
}

fn scoped_receipt_current(
    conn: &Connection,
    scope: &ConversationScope,
    receipt: u64,
) -> Result<bool, CommitError> {
    let chain = conn
        .prepare_cached(
            "SELECT d.decision_id,d.external_id,r.sequence
         FROM events r JOIN platform_deliveries d ON d.decision_id=r.causation_id
         JOIN events i ON i.sequence=d.intent_sequence AND i.task_attempt_ref=r.task_attempt_ref
         WHERE r.sequence=?1 AND r.sequence>i.sequence AND r.kind='delivery.acknowledged'
           AND d.state='acknowledged' AND d.external_id IS NOT NULL AND r.visibility='private'
           AND r.conversation_platform=?2 AND r.conversation_account=?3 AND r.conversation_kind=?4
           AND r.conversation_id=?5 AND r.conversation_thread IS ?6
           AND NOT EXISTS (SELECT 1 FROM suppressions s
               WHERE s.source_sequence IN (r.sequence,i.sequence))",
        )
        .map_err(db_error)?
        .query_row(
            params![
                signed(receipt)?,
                scope.platform.as_str(),
                scope.account,
                scope.kind.as_str(),
                scope.conversation,
                scope.thread
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()
        .map_err(db_error)?;
    let Some((decision, response, sequence)) = chain else {
        return Ok(false);
    };
    Ok(
        crate::storage::perception::delivery::current_decision(conn, scope, &decision)?
            && message_unchanged(conn, scope, &response, sequence)?,
    )
}

impl SqliteStore {
    pub fn local_chat_scope_for(
        &self,
        decision: &str,
    ) -> Result<Option<ConversationScope>, CommitError> {
        local_scope(&self.conn, decision)
    }

    pub fn scoped_relationship(
        &self,
        scope: &ConversationScope,
        actor: &ActorId,
        now: u64,
    ) -> Result<Option<RelationshipView>, CommitError> {
        let evidence = self.social_interactions(scope, actor, None, RELATIONSHIP_WINDOW)?;
        Ok(RelationshipView::from_evidence(&evidence, now))
    }

    pub fn social_interactions(
        &self,
        scope: &ConversationScope,
        actor: &ActorId,
        before_sequence: Option<u64>,
        limit: usize,
    ) -> Result<Vec<InteractionEvidence>, CommitError> {
        if !valid_perception_id(actor.as_str()) || !(1..=128).contains(&limit) {
            return Err(CommitError::InvalidInput);
        }
        let encoded = encode_scope(scope)?;
        let mut statement = self.conn.prepare_cached(
            "SELECT s.event_sequence,s.observed_at_ms,s.addressed_entity,s.reciprocal_sequence,
                    p.decision_id
             FROM social_interactions s JOIN participation p ON p.event_sequence=s.event_sequence
             WHERE s.scope_json=?1 AND s.actor_id=?2 AND s.event_sequence < ?3
               AND NOT EXISTS (SELECT 1 FROM suppressions x WHERE x.source_sequence=s.event_sequence)
             ORDER BY s.event_sequence DESC LIMIT ?4",
        ).map_err(db_error)?;
        let candidates = statement
            .query_map(
                params![
                    encoded,
                    actor.as_str(),
                    before_sequence.map(signed).transpose()?.unwrap_or(i64::MAX),
                    limit as i64
                ],
                |row| {
                    Ok((
                        InteractionEvidence {
                            event_sequence: number(row, 0)?,
                            observed_at_ms: number(row, 1)?,
                            addressed_entity: row.get(2)?,
                            reciprocal_sequence: row
                                .get::<_, Option<i64>>(3)?
                                .map(u64::try_from)
                                .transpose()
                                .map_err(|_| rusqlite::Error::InvalidQuery)?,
                        },
                        row.get::<_, String>(4)?,
                    ))
                },
            )
            .map_err(db_error)?;
        let mut evidence = Vec::new();
        for candidate in candidates {
            let (mut row, decision) = candidate.map_err(db_error)?;
            if scope.platform != aelia_domain::Platform::LocalChat
                && !crate::storage::perception::delivery::current_decision(
                    &self.conn, scope, &decision,
                )?
            {
                continue;
            }
            if let Some(receipt) = row.reciprocal_sequence
                && !scoped_receipt_current(&self.conn, scope, receipt)?
            {
                row.reciprocal_sequence = None;
            }
            evidence.push(row);
        }
        Ok(evidence)
    }
}
