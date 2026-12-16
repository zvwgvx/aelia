//! Fail-closed authorization for normalized platform input.

use aelia_domain::{ConversationScope, PerceptionConfig, SecretRef};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngressDecision {
    Denied,
    ObserveOnly,
    ObserveAndReply,
}

pub struct PerceptionPolicy<'a> {
    config: &'a PerceptionConfig,
}

impl<'a> PerceptionPolicy<'a> {
    pub fn new(config: &'a PerceptionConfig) -> Self {
        Self { config }
    }

    pub fn authorize(&self, scope: &ConversationScope) -> IngressDecision {
        let Some(adapter) = self.config.adapters.iter().find(|adapter| {
            adapter.platform == scope.platform
                && adapter.account == scope.account
                && adapter.enabled
                && !matches!(adapter.secret_ref, SecretRef::Unavailable)
        }) else {
            return IngressDecision::Denied;
        };
        let Some(rule) = adapter.allowed_scopes.iter().find(|rule| {
            rule.kind == scope.kind
                && rule.conversation == scope.conversation
                && rule.thread == scope.thread
        }) else {
            return IngressDecision::Denied;
        };
        if !rule.observe {
            IngressDecision::Denied
        } else if rule.reply {
            IngressDecision::ObserveAndReply
        } else {
            IngressDecision::ObserveOnly
        }
    }
}
