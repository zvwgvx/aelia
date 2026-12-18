use crate::storage::{
    SqliteStore,
    memory::outbox::validate_provider_binding,
    perception::ingress::{db_error, ensure_unpaused, signed},
};
use aelia_domain::{CommitError, MemoryBinding, MemoryOperationStatus, valid_perception_id};
use rusqlite::{OptionalExtension, TransactionBehavior, params};

const REFRESH_INTERVAL_MS: u64 = 60_000;
const REFRESH_LIMIT: i64 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelRefreshState {
    Submitting,
    Pending,
    Succeeded,
    Failed,
    Uncertain,
    Stale,
}

pub struct ModelRefresh {
    bank: String,
    model: String,
    revision: u64,
    started: u64,
}
impl ModelRefresh {
    pub fn model(&self) -> &str {
        &self.model
    }
    pub fn bank(&self) -> &str {
        &self.bank
    }
}

impl SqliteStore {
    pub fn adopt_memory_policy(
        &mut self,
        binding: &MemoryBinding,
        fingerprint: &str,
    ) -> Result<MemoryBinding, CommitError> {
        if fingerprint.len() != 64 || !fingerprint.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(CommitError::InvalidInput);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        ensure_unpaused(&tx)?;
        validate_provider_binding(&tx, binding)?;
        let previous: Option<String> = tx
            .query_row(
                "SELECT policy_fingerprint FROM memory_bindings WHERE bank=?1",
                [&binding.bank],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if previous.as_deref() == Some(fingerprint) {
            return Ok(binding.clone());
        }
        let existing_projection:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM memory_projection_links WHERE bank=?1)
            OR EXISTS(SELECT 1 FROM memory_model_refreshes WHERE bank=?1)
            OR EXISTS(SELECT 1 FROM outbox o JOIN events e ON e.sequence=o.source_sequence
                WHERE o.destination='memory' AND o.attempt>0 AND o.bank_revision=?2
                AND e.conversation_platform IS ?3 AND e.conversation_account IS ?4 AND e.conversation_kind IS ?5
                AND e.conversation_id IS ?6 AND e.conversation_thread IS ?7)",
            params![binding.bank,signed(binding.revision)?,binding.conversation.as_ref().map(|s|s.platform.as_str()),
                binding.conversation.as_ref().map(|s|s.account.as_str()),binding.conversation.as_ref().map(|s|s.kind.as_str()),
                binding.conversation.as_ref().map(|s|s.conversation.as_str()),binding.conversation.as_ref().and_then(|s|s.thread.as_deref())],
            |r|r.get(0)).map_err(db_error)?;
        let revision = if previous.is_some() || existing_projection {
            binding
                .revision
                .checked_add(1)
                .ok_or(CommitError::Unavailable)?
        } else {
            binding.revision
        };
        tx.execute(
            "UPDATE memory_bindings SET policy_fingerprint=?1,revision=?2 WHERE bank=?3",
            params![fingerprint, signed(revision)?, binding.bank],
        )
        .map_err(db_error)?;
        if revision != binding.revision {
            tx.execute("UPDATE memory_projection_links SET state='stale' WHERE bank=?1 AND state='current'",[&binding.bank]).map_err(db_error)?;
            tx.execute("UPDATE memory_model_refreshes SET state='stale' WHERE bank=?1 AND state IN ('succeeded','failed')",[&binding.bank]).map_err(db_error)?;
        }
        tx.commit().map_err(db_error)?;
        Ok(MemoryBinding {
            revision,
            ..binding.clone()
        })
    }

    pub fn reserve_model_refresh(
        &mut self,
        binding: &MemoryBinding,
        model: &str,
        now: u64,
    ) -> Result<ModelRefresh, CommitError> {
        if !valid_perception_id(model) {
            return Err(CommitError::InvalidInput);
        }
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(db_error)?;
        ensure_unpaused(&tx)?;
        validate_provider_binding(&tx, binding)?;
        let existing=tx.query_row("SELECT state,last_started_ms,refresh_count FROM memory_model_refreshes WHERE bank=?1 AND model=?2",
            params![binding.bank,model],|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?)),
        ).optional().map_err(db_error)?;
        if let Some((ref state, last, count)) = existing
            && (matches!(state.as_str(), "submitting" | "pending" | "uncertain")
                || count >= REFRESH_LIMIT
                || u64::try_from(last)
                    .ok()
                    .and_then(|last| now.checked_sub(last))
                    .is_none_or(|elapsed| elapsed < REFRESH_INTERVAL_MS))
        {
            return Err(CommitError::Busy);
        }
        self.admit_storage(
            u64::from(existing.is_none()),
            crate::storage::pressure::WRITE_HEADROOM_BYTES,
        )?;
        tx.execute("INSERT INTO memory_model_refreshes VALUES(?1,?2,?3,'submitting',NULL,?4,?4,1)
            ON CONFLICT(bank,model) DO UPDATE SET bank_revision=excluded.bank_revision,state='submitting',operation_ref=NULL,
            last_started_ms=excluded.last_started_ms,updated_at_ms=excluded.updated_at_ms,refresh_count=refresh_count+1",
            params![binding.bank,model,signed(binding.revision)?,signed(now)?],
        ).map_err(db_error)?;
        self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
        tx.commit().map_err(db_error)?;
        Ok(ModelRefresh {
            bank: binding.bank.clone(),
            model: model.into(),
            revision: binding.revision,
            started: now,
        })
    }

    pub fn record_model_submission(
        &mut self,
        claim: &ModelRefresh,
        operation: Option<&str>,
        now: u64,
    ) -> Result<(), CommitError> {
        if now < claim.started || operation.is_some_and(|id| !valid_perception_id(id)) {
            return Err(CommitError::InvalidInput);
        }
        let changed=self.conn.execute("UPDATE memory_model_refreshes SET state=?1,operation_ref=?2,updated_at_ms=?3
            WHERE bank=?4 AND model=?5 AND bank_revision=?6 AND last_started_ms=?7 AND state='submitting'",
            params![if operation.is_some(){"pending"}else{"uncertain"},operation,signed(now)?,claim.bank,claim.model,signed(claim.revision)?,signed(claim.started)?],
        ).map_err(db_error)?;
        if changed == 1 {
            Ok(())
        } else {
            Err(CommitError::Busy)
        }
    }

    pub fn model_refresh_operation(
        &self,
        binding: &MemoryBinding,
        model: &str,
    ) -> Result<Option<String>, CommitError> {
        validate_provider_binding(&self.conn, binding)?;
        self.conn.query_row("SELECT operation_ref FROM memory_model_refreshes WHERE bank=?1 AND model=?2 AND state='pending'",
            params![binding.bank,model],|r|r.get(0),
        ).optional().map_err(db_error)
    }

    pub fn record_model_poll(
        &mut self,
        binding: &MemoryBinding,
        model: &str,
        operation: &str,
        status: MemoryOperationStatus,
        now: u64,
    ) -> Result<ModelRefreshState, CommitError> {
        validate_provider_binding(&self.conn, binding)?;
        if !valid_perception_id(model) || !valid_perception_id(operation) {
            return Err(CommitError::InvalidInput);
        }
        let submitted_revision:i64=self.conn.query_row("SELECT bank_revision FROM memory_model_refreshes WHERE bank=?1 AND model=?2 AND operation_ref=?3 AND state='pending'",
            params![binding.bank,model,operation],|r|r.get(0)).optional().map_err(db_error)?.ok_or(CommitError::Busy)?;
        let (mut state, mut label) = match status {
            MemoryOperationStatus::Pending | MemoryOperationStatus::Processing => {
                (ModelRefreshState::Pending, "pending")
            }
            MemoryOperationStatus::Completed => (ModelRefreshState::Succeeded, "succeeded"),
            MemoryOperationStatus::Failed | MemoryOperationStatus::Cancelled => {
                (ModelRefreshState::Failed, "failed")
            }
            MemoryOperationStatus::NotFound => (ModelRefreshState::Uncertain, "uncertain"),
        };
        if state == ModelRefreshState::Succeeded && submitted_revision != signed(binding.revision)?
        {
            state = ModelRefreshState::Stale;
            label = "stale";
        }
        let changed=self.conn.execute("UPDATE memory_model_refreshes SET state=?1,updated_at_ms=?2
            WHERE bank=?3 AND model=?4 AND bank_revision=?5 AND operation_ref=?6 AND state='pending' AND updated_at_ms<=?2",
            params![label,signed(now)?,binding.bank,model,submitted_revision,operation],
        ).map_err(db_error)?;
        if changed == 1 {
            Ok(state)
        } else {
            Err(CommitError::Busy)
        }
    }

    pub fn validate_model_readback(
        &self,
        binding: &MemoryBinding,
        model: &str,
    ) -> Result<(), CommitError> {
        validate_provider_binding(&self.conn, binding)?;
        let row = self
            .conn
            .query_row(
                "SELECT state,bank_revision FROM memory_model_refreshes WHERE bank=?1 AND model=?2",
                params![binding.bank, model],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()
            .map_err(db_error)?;
        match row {
            None => Ok(()),
            Some((state, revision))
                if matches!(state.as_str(), "succeeded" | "failed")
                    && revision == signed(binding.revision)? =>
            {
                Ok(())
            }
            _ => Err(CommitError::Busy),
        }
    }

    pub fn recover_model_refreshes(&mut self) -> Result<(), CommitError> {
        self.conn
            .execute(
                "UPDATE memory_model_refreshes SET state='uncertain' WHERE state='submitting'",
                [],
            )
            .map_err(db_error)?;
        Ok(())
    }
}
