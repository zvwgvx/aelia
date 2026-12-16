use crate::ConversationScope;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplyGrant {
    pub scope: ConversationScope,
    pub revision: u64,
    pub policy_revision: u64,
    pub expires_at: u64,
}

impl ReplyGrant {
    pub fn is_valid(&self) -> bool {
        self.scope.is_valid() && self.revision > 0 && self.expires_at > 0
    }

    pub fn allows(&self, scope: &ConversationScope, policy_revision: u64, now: u64) -> bool {
        &self.scope == scope && self.policy_revision == policy_revision && now < self.expires_at
    }
}
