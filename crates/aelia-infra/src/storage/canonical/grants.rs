use crate::storage::{
    SqliteStore,
    perception::ingress::{db_error, signed},
    perception::participation::append_event,
};
use aelia_domain::{CommitError, ConversationScope, ReplyGrant};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

impl SqliteStore {
    pub fn limit_reply_grant(
        &mut self,
        grant: &ReplyGrant,
        expected: Option<u64>,
        now: u64,
    ) -> Result<(), CommitError> {
        if !grant.is_valid() || now >= grant.expires_at {
            return Err(CommitError::InvalidInput);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let current = read_reply_grant(&tx, &grant.scope)?;
        let actual = current.as_ref().map(|previous| previous.revision);
        if actual != expected
            || grant.revision
                != actual
                    .unwrap_or(0)
                    .checked_add(1)
                    .ok_or(CommitError::Unavailable)?
        {
            return Err(CommitError::RevisionConflict {
                actual: actual.unwrap_or(0),
            });
        }
        let scope = &grant.scope;
        tx.execute("INSERT INTO reply_grants VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
            ON CONFLICT(platform,account,conversation_kind,conversation_id,thread) DO UPDATE SET
            revision=excluded.revision,policy_revision=excluded.policy_revision,expires_at_ms=excluded.expires_at_ms",
            params![scope.platform.as_str(),scope.account,scope.kind.as_str(),scope.conversation,scope.thread.as_deref().unwrap_or_default(),
                signed(grant.revision)?,&grant.policy_revision.to_le_bytes()[..],signed(grant.expires_at)?],
        ).map_err(db_error)?;
        let seq = append_event(&tx, &self.entity, "authority.reply_grant_limited", None)?;
        tx.execute("UPDATE events SET visibility='private', conversation_platform=?1,conversation_account=?2,conversation_kind=?3,
            conversation_id=?4,conversation_thread=?5 WHERE sequence=?6",
            params![scope.platform.as_str(),scope.account,scope.kind.as_str(),scope.conversation,scope.thread,signed(seq)?],
        ).map_err(db_error)?;
        tx.commit().map_err(db_error)
    }

    pub fn reply_grant(
        &self,
        scope: &ConversationScope,
    ) -> Result<Option<ReplyGrant>, CommitError> {
        read_reply_grant(&self.conn, scope)
    }
}

pub(in crate::storage) fn read_reply_grant(
    conn: &Connection,
    scope: &ConversationScope,
) -> Result<Option<ReplyGrant>, CommitError> {
    if !scope.is_valid() {
        return Err(CommitError::InvalidInput);
    }
    let record=conn.query_row("SELECT revision,policy_revision,expires_at_ms FROM reply_grants
        WHERE platform=?1 AND account=?2 AND conversation_kind=?3 AND conversation_id=?4 AND thread=?5",
        params![scope.platform.as_str(),scope.account,scope.kind.as_str(),scope.conversation,scope.thread.as_deref().unwrap_or_default()],
        |r|Ok((r.get::<_,i64>(0)?,r.get::<_,Vec<u8>>(1)?,r.get::<_,i64>(2)?)),
    ).optional().map_err(db_error)?;
    record
        .map(|(revision, policy, expiry)| {
            Ok(ReplyGrant {
                scope: scope.clone(),
                revision: u64::try_from(revision).map_err(|_| CommitError::Unavailable)?,
                policy_revision: u64::from_le_bytes(
                    policy.try_into().map_err(|_| CommitError::Unavailable)?,
                ),
                expires_at: u64::try_from(expiry).map_err(|_| CommitError::Unavailable)?,
            })
        })
        .transpose()
}
