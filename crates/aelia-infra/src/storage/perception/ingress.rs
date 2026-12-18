use crate::storage::SqliteStore;
use aelia_domain::{
    CheckpointTransition, CommitError, IngressReceipt, Platform, ReplayStatus, SourceAccount,
    SourceCheckpoint, valid_perception_id,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

const RESET_AFTER_MS: u64 = 6 * 24 * 60 * 60 * 1_000;
const EXPIRES_AFTER_MS: u64 = 24 * 60 * 60 * 1_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceRecovery {
    pub checkpoint: Option<SourceCheckpoint>,
    pub transient_payload_unrecoverable: bool,
    pub possible_gap: bool,
}

impl SqliteStore {
    pub fn source_checkpoint(
        &self,
        account: &SourceAccount,
    ) -> Result<Option<SourceCheckpoint>, CommitError> {
        validate_account(account)?;
        read_checkpoint(&self.conn, account)
    }

    pub fn source_recovery(
        &self,
        account: &SourceAccount,
        now_ms: u64,
    ) -> Result<SourceRecovery, CommitError> {
        let checkpoint = self.source_checkpoint(account)?;
        let transient_payload_unrecoverable = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM source_terminals WHERE platform=?1 AND account=?2 AND volatile=1)",
            params![account.platform.as_str(), account.account], |row| row.get(0),
        ).map_err(db_error)?;
        let possible_gap = checkpoint.as_ref().is_none_or(|value| {
            now_ms
                .checked_sub(value.last_observed_at_ms)
                .is_none_or(|idle| idle >= EXPIRES_AFTER_MS)
        });
        Ok(SourceRecovery {
            checkpoint,
            transient_payload_unrecoverable,
            possible_gap,
        })
    }

    pub fn reconcile_source(
        &self,
        account: &SourceAccount,
        update_id: i64,
        now_ms: u64,
    ) -> Result<ReplayStatus, CommitError> {
        validate_account(account)?;
        let cursor = update_id
            .checked_add(1)
            .filter(|cursor| *cursor > 1)
            .ok_or(CommitError::InvalidInput)?;
        let checkpoint = read_checkpoint(&self.conn, account)?;
        replay_status(&self.conn, account, cursor, now_ms, checkpoint.as_ref())
    }

    pub fn commit_source_checkpoint(
        &mut self,
        transition: &CheckpointTransition,
        receipt: IngressReceipt,
    ) -> Result<(), CommitError> {
        let result = self.commit_source_checkpoint_inner(transition, receipt);
        if result.is_err()
            && let Some(failed) = &mut self.ingress_prefix
        {
            *failed = true;
        }
        result
    }

    fn commit_source_checkpoint_inner(
        &mut self,
        transition: &CheckpointTransition,
        receipt: IngressReceipt,
    ) -> Result<(), CommitError> {
        if !matches!(
            receipt,
            IngressReceipt::IgnoredByPolicy | IngressReceipt::Duplicate
        ) {
            return Err(CommitError::InvalidInput);
        }
        let tx = if self.conn.is_autocommit() {
            Some(
                rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
                    .map_err(db_error)?,
            )
        } else {
            None
        };
        ensure_unpaused(&self.conn)?;
        validate_account(&transition.next.account)?;
        if read_checkpoint(&self.conn, &transition.next.account)?.as_ref() == Some(&transition.next)
        {
            return Ok(());
        }
        self.admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
        write_checkpoint(&self.conn, transition, receipt, None)?;
        if let Some(tx) = tx {
            self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
            tx.commit().map_err(db_error)?;
        }
        Ok(())
    }
}

fn validate_account(account: &SourceAccount) -> Result<(), CommitError> {
    if account.platform != Platform::TelegramBot || !valid_perception_id(&account.account) {
        return Err(CommitError::InvalidInput);
    }
    Ok(())
}

fn replay_status(
    conn: &Connection,
    account: &SourceAccount,
    cursor: i64,
    now_ms: u64,
    checkpoint: Option<&SourceCheckpoint>,
) -> Result<ReplayStatus, CommitError> {
    let Some(checkpoint) = checkpoint else {
        return Ok(ReplayStatus::New);
    };
    let Some(idle) = now_ms.checked_sub(checkpoint.last_observed_at_ms) else {
        return Ok(ReplayStatus::Uncertain);
    };
    if checkpoint.last_observed_at_ms == 0 {
        return Ok(ReplayStatus::Uncertain);
    }
    let terminal_at = conn.query_row(
        "SELECT last_observed_at_ms FROM source_terminals WHERE platform=?1 AND account=?2 AND cursor=?3 ORDER BY epoch DESC LIMIT 1",
        params![account.platform.as_str(), account.account, cursor], |row| row.get::<_, i64>(0),
    ).optional().map_err(db_error)?;
    Ok(match terminal_at {
        Some(at)
            if u64::try_from(at)
                .ok()
                .and_then(|at| now_ms.checked_sub(at))
                .is_some_and(|elapsed| elapsed < EXPIRES_AFTER_MS) =>
        {
            ReplayStatus::AlreadyTerminal
        }
        Some(_) => ReplayStatus::Uncertain,
        None if idle >= RESET_AFTER_MS || cursor > checkpoint.cursor => ReplayStatus::New,
        None => ReplayStatus::Uncertain,
    })
}

pub(in crate::storage) fn write_checkpoint(
    conn: &Connection,
    transition: &CheckpointTransition,
    receipt: IngressReceipt,
    decision_sequence: Option<u64>,
) -> Result<(), CommitError> {
    let next = &transition.next;
    let account = &next.account;
    validate_account(account)?;
    if next.cursor <= 1 || next.epoch == 0 || next.last_observed_at_ms == 0 {
        return Err(CommitError::InvalidInput);
    }
    if let Some(expected) = transition.expected.as_ref()
        && expected.account == next.account
        && expected.epoch == next.epoch
        && next.cursor > expected.cursor
        && next
            .last_observed_at_ms
            .checked_sub(expected.last_observed_at_ms)
            .is_some_and(|elapsed| elapsed < RESET_AFTER_MS)
        && receipt != IngressReceipt::Duplicate
    {
        let volatile = match receipt {
            IngressReceipt::AcceptedTransient if decision_sequence.is_some() => true,
            IngressReceipt::IgnoredByPolicy if decision_sequence.is_none() => false,
            _ => return Err(CommitError::InvalidInput),
        };
        let changed = conn.prepare_cached(
            "UPDATE source_checkpoints SET cursor=?1,last_observed_at_ms=?2,policy_revision=?3
             WHERE platform=?4 AND account=?5 AND epoch=?6 AND cursor=?7 AND last_observed_at_ms=?8 AND policy_revision=?9",
        ).map_err(db_error)?.execute(params![next.cursor,signed(next.last_observed_at_ms)?,
            &next.policy_revision.to_le_bytes()[..],account.platform.as_str(),account.account,signed(next.epoch)?,
            expected.cursor,signed(expected.last_observed_at_ms)?,&expected.policy_revision.to_le_bytes()[..]]).map_err(db_error)?;
        if changed == 1 {
            return insert_terminal(conn, next, volatile, decision_sequence);
        }
    }
    let current = read_checkpoint(conn, account)?;
    if current.as_ref() == Some(next) {
        return Ok(());
    }
    if current != transition.expected {
        return Err(CommitError::Busy);
    }
    match current.as_ref() {
        None if next.epoch == 1 && receipt != IngressReceipt::Duplicate => {}
        Some(prior)
            if prior.epoch == next.epoch
                && next.cursor > prior.cursor
                && next.last_observed_at_ms >= prior.last_observed_at_ms
                && next.last_observed_at_ms - prior.last_observed_at_ms < RESET_AFTER_MS
                && receipt != IngressReceipt::Duplicate => {}
        Some(prior) if prior.epoch.checked_add(1) == Some(next.epoch) => {
            let required = if receipt == IngressReceipt::Duplicate {
                ReplayStatus::AlreadyTerminal
            } else {
                ReplayStatus::New
            };
            if replay_status(
                conn,
                account,
                next.cursor,
                next.last_observed_at_ms,
                Some(prior),
            )? != required
            {
                return Err(CommitError::InvalidInput);
            }
        }
        _ => return Err(CommitError::InvalidInput),
    }
    let epoch = signed(next.epoch)?;
    let observed = signed(next.last_observed_at_ms)?;
    let volatile = match receipt {
        IngressReceipt::AcceptedTransient if decision_sequence.is_some() => true,
        IngressReceipt::IgnoredByPolicy if decision_sequence.is_none() => false,
        IngressReceipt::Duplicate if decision_sequence.is_none() => conn.query_row(
            "SELECT volatile FROM source_terminals WHERE platform=?1 AND account=?2 AND cursor=?3 ORDER BY epoch DESC LIMIT 1",
            params![account.platform.as_str(), account.account, next.cursor], |row| row.get(0),
        ).map_err(db_error)?,
        _ => return Err(CommitError::InvalidInput),
    };
    insert_terminal(conn, next, volatile, decision_sequence)?;
    conn.execute(
        "INSERT INTO source_checkpoints VALUES (?1,?2,?3,?4,?5,?6)
         ON CONFLICT(platform,account) DO UPDATE SET epoch=excluded.epoch, cursor=excluded.cursor,
         last_observed_at_ms=excluded.last_observed_at_ms, policy_revision=excluded.policy_revision",
        params![account.platform.as_str(), account.account, epoch, next.cursor, observed, &next.policy_revision.to_le_bytes()[..]],
    ).map_err(db_error)?;
    Ok(())
}

fn insert_terminal(
    conn: &Connection,
    next: &SourceCheckpoint,
    volatile: bool,
    decision_sequence: Option<u64>,
) -> Result<(), CommitError> {
    conn.prepare_cached("INSERT INTO source_terminals VALUES (?1,?2,?3,?4,?5,?6,?7)")
        .map_err(db_error)?
        .execute(params![
            next.account.platform.as_str(),
            next.account.account,
            signed(next.epoch)?,
            next.cursor,
            signed(next.last_observed_at_ms)?,
            volatile,
            decision_sequence.map(signed).transpose()?
        ])
        .map_err(db_error)?;
    Ok(())
}

fn read_checkpoint(
    conn: &Connection,
    account: &SourceAccount,
) -> Result<Option<SourceCheckpoint>, CommitError> {
    let result = conn.prepare_cached(
        "SELECT epoch,cursor,last_observed_at_ms,policy_revision FROM source_checkpoints WHERE platform=?1 AND account=?2",
    ).map_err(db_error)?.query_row(
        params![account.platform.as_str(), account.account],
        |row| Ok((row.get::<_, i64>(0)?, row.get(1)?, row.get::<_, i64>(2)?, row.get::<_, Vec<u8>>(3)?)),
    ).optional().map_err(db_error)?;
    result
        .map(|(epoch, cursor, observed, policy)| {
            Ok(SourceCheckpoint {
                account: account.clone(),
                epoch: u64::try_from(epoch).map_err(|_| CommitError::Unavailable)?,
                cursor,
                last_observed_at_ms: u64::try_from(observed)
                    .map_err(|_| CommitError::Unavailable)?,
                policy_revision: u64::from_le_bytes(
                    policy.try_into().map_err(|_| CommitError::Unavailable)?,
                ),
            })
        })
        .transpose()
}

pub(in crate::storage) fn ensure_unpaused(conn: &Connection) -> Result<(), CommitError> {
    let paused: bool = conn
        .prepare_cached("SELECT paused FROM controller_control WHERE singleton=1")
        .map_err(db_error)?
        .query_row([], |row| row.get(0))
        .map_err(db_error)?;
    if paused {
        Err(CommitError::Busy)
    } else {
        Ok(())
    }
}

pub(in crate::storage) fn signed(value: u64) -> Result<i64, CommitError> {
    i64::try_from(value).map_err(|_| CommitError::InvalidInput)
}

pub(in crate::storage) fn db_error(error: rusqlite::Error) -> CommitError {
    match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            CommitError::Busy
        }
        _ => CommitError::Unavailable,
    }
}
