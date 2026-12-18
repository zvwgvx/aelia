use crate::storage::{
    SqliteStore,
    perception::ingress::{db_error, signed},
};
use aelia_domain::{
    CommitError, ConversationScope, EntityId, EventEnvelope, EventPayload, EventProvenance,
    EventScope, EventSource, RetentionClass, SourceEventIdentity,
};
use rusqlite::{OptionalExtension, Row, params};

impl SqliteStore {
    pub fn read_envelope(
        &self,
        sequence: u64,
        scope: Option<&ConversationScope>,
    ) -> Result<Option<EventEnvelope>, CommitError> {
        if scope.is_some_and(|scope| !scope.is_valid()) {
            return Err(CommitError::InvalidInput);
        }
        self.conn.query_row(
            "SELECT schema_version,event_id,entity_id,sequence,kind,state_revision,identity_revision,base_state_revision,
                task_ref,task_attempt_ref,context_ref,occurred_at,observed_at,ingested_at_ms,source,actor_id,actor_type,source_kind,
                source_event_id,correlation_id,causation_id,provenance_ref,verification,visibility,retention_class,memory_eligible,
                approved_text,state_value,payload_json
             FROM events WHERE sequence=?1 AND fingerprint_version=2
                AND conversation_platform IS ?2 AND conversation_account IS ?3 AND conversation_kind IS ?4
                AND conversation_id IS ?5 AND conversation_thread IS ?6
                AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1)",
            params![signed(sequence)?, scope.map(|s| s.platform.as_str()), scope.map(|s| s.account.as_str()),
                scope.map(|s| s.kind.as_str()), scope.map(|s| s.conversation.as_str()), scope.and_then(|s| s.thread.as_deref())],
            |row| decode(row, scope),
        ).optional().map_err(db_error)
    }
}

fn decode(row: &Row<'_>, scope: Option<&ConversationScope>) -> rusqlite::Result<EventEnvelope> {
    let retention_class = match row.get::<_, String>(24)?.as_str() {
        "journal" => RetentionClass::Journal,
        "index_eligible" => RetentionClass::IndexEligible,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    let payload = if let Some(text) = row.get::<_, Option<String>>(26)? {
        EventPayload::Experience { text }
    } else if let Some(value) = row.get::<_, Option<i64>>(27)? {
        EventPayload::StateChanged { value }
    } else {
        let json = row.get::<_, String>(28)?;
        let value: serde_json::Value =
            serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let kind = value
            .get("payload")
            .and_then(serde_json::Value::as_str)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        let json = value
            .get("data")
            .ok_or(rusqlite::Error::InvalidQuery)?
            .to_string();
        EventPayload::Generic {
            kind: kind.into(),
            json,
        }
    };
    Ok(EventEnvelope {
        schema_version: row.get(0)?,
        event_id: row.get(1)?,
        entity_id: EntityId::new(row.get::<_, String>(2)?),
        sequence: number(row, 3)?.ok_or(rusqlite::Error::InvalidQuery)?,
        kind: row.get(4)?,
        state_revision: number(row, 5)?.ok_or(rusqlite::Error::InvalidQuery)?,
        identity_revision: number(row, 6)?.ok_or(rusqlite::Error::InvalidQuery)?,
        base_state_revision: number(row, 7)?,
        task_ref: row.get(8)?,
        task_attempt_ref: row.get(9)?,
        context_ref: row.get(10)?,
        occurred_at: number(row, 11)?,
        observed_at: number(row, 12)?.ok_or(rusqlite::Error::InvalidQuery)?,
        ingested_at: number(row, 13)?.ok_or(rusqlite::Error::InvalidQuery)?,
        source: EventSource {
            adapter_id: row.get(14)?,
            actor_id: row.get(15)?,
            actor_type: row.get(16)?,
            source_kind: row.get(17)?,
        },
        source_identity: row.get::<_, Option<String>>(18)?.map_or(
            SourceEventIdentity::Unavailable,
            SourceEventIdentity::Stable,
        ),
        correlation_id: row.get(19)?,
        causation_id: row.get(20)?,
        provenance: EventProvenance {
            source_ref: row.get(21)?,
            verification: row.get(22)?,
        },
        scope: EventScope {
            visibility: row.get(23)?,
            conversation: scope.cloned(),
            retention_class,
            memory_eligible: row.get(25)?,
        },
        payload,
    })
}

fn number(row: &Row<'_>, column: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(column)?
        .map(|number| {
            u64::try_from(number)
                .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, number))
        })
        .transpose()
}
