use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Scope {
    principal: String,
    conversation: String,
}

impl Scope {
    pub fn new(principal: &str, conversation: &str) -> Self {
        Self {
            principal: principal.into(),
            conversation: conversation.into(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Evidence {
    source_id: String,
    revision: u64,
    scope: Scope,
    text: String,
}

impl Evidence {
    pub fn new(source_id: &str, revision: u64, scope: Scope, text: &str) -> Self {
        Self {
            source_id: source_id.into(),
            revision,
            scope,
            text: text.into(),
        }
    }
    pub fn text(&self) -> &str {
        &self.text
    }
    pub fn source(&self) -> (&str, u64) {
        (&self.source_id, self.revision)
    }
    pub fn belongs_to(&self, scope: &Scope) -> bool {
        &self.scope == scope
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum ContextError {
    PrivilegedBudgetExceeded,
    ConflictingEvidence,
}

pub struct ContextManifest<'a> {
    rules: &'a str,
    identity: &'a str,
    identity_revision: u64,
    evidence: Vec<&'a Evidence>,
}

impl<'a> ContextManifest<'a> {
    pub fn rules(&self) -> &'a str {
        self.rules
    }
    pub fn identity(&self) -> (&'a str, u64) {
        (self.identity, self.identity_revision)
    }
    pub fn evidence(&self) -> &[&'a Evidence] {
        &self.evidence
    }
}

pub struct ContextBuilder<'a> {
    rules: &'a str,
    identity: &'a str,
    identity_revision: u64,
}

impl<'a> ContextBuilder<'a> {
    pub fn new(rules: &'a str, identity: &'a str, identity_revision: u64) -> Self {
        Self {
            rules,
            identity,
            identity_revision,
        }
    }

    /// The local byte budget is not a provider token budget. The adapter must
    /// measure the serialized request before enabling inference.
    pub fn build<'b>(
        &'b self,
        scope: &Scope,
        evidence: &'b [Evidence],
        bytes: usize,
    ) -> Result<ContextManifest<'b>, ContextError> {
        let mut remaining = bytes
            .checked_sub(self.rules.len().saturating_add(self.identity.len()))
            .ok_or(ContextError::PrivilegedBudgetExceeded)?;
        let mut latest = HashMap::<&str, u64>::new();
        let mut by_revision = HashMap::<(&str, u64), &str>::new();
        for item in evidence.iter().filter(|item| &item.scope == scope) {
            if by_revision
                .insert((&item.source_id, item.revision), &item.text)
                .is_some_and(|old| old != item.text)
            {
                return Err(ContextError::ConflictingEvidence);
            }
            latest
                .entry(&item.source_id)
                .and_modify(|revision| *revision = (*revision).max(item.revision))
                .or_insert(item.revision);
        }
        let mut seen = HashSet::new();
        let mut selected = Vec::new();
        for item in evidence.iter().filter(|item| &item.scope == scope) {
            if latest.get(item.source_id.as_str()) == Some(&item.revision)
                && seen.insert(&item.source_id)
            {
                let size = item.source_id.len().saturating_add(item.text.len());
                if size <= remaining {
                    remaining -= size;
                    selected.push(item);
                }
            }
        }
        Ok(ContextManifest {
            rules: self.rules,
            identity: self.identity,
            identity_revision: self.identity_revision,
            evidence: selected,
        })
    }
}
