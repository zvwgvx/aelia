pub mod prompts;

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
    deletion_generation: Option<u64>,
    source_time: aelia_domain::MemorySourceTime,
    scope: Scope,
    text: String,
}

impl Evidence {
    pub fn new(source_id: &str, revision: u64, scope: Scope, text: &str) -> Self {
        Self {
            source_id: source_id.into(),
            revision,
            deletion_generation: None,
            source_time: aelia_domain::MemorySourceTime::default(),
            scope,
            text: text.into(),
        }
    }
    pub fn from_retained(
        entity: &aelia_domain::EntityId,
        source: &aelia_domain::Provenance,
        text: &str,
    ) -> Self {
        Self {
            source_id: source.source_id.clone(),
            revision: source.source_revision,
            deletion_generation: Some(source.deletion_generation),
            source_time: aelia_domain::MemorySourceTime::default(),
            scope: Scope::new(entity.as_str(), &source.scope),
            text: text.into(),
        }
    }
    pub fn with_source_time(mut self, source_time: aelia_domain::MemorySourceTime) -> Self {
        self.source_time = source_time;
        self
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
    StaleIdentity,
    RequestBudgetExceeded,
}

type LocalAttribution<'a> = (
    Option<&'a aelia_domain::ActorId>,
    Option<&'a aelia_domain::EntityId>,
);

pub struct WorkingContextItem<'a> {
    pub sequence: u64,
    pub input: bool,
    pub speaker: Option<&'a str>,
    pub addressed: Option<&'a str>,
    pub text: &'a str,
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

    pub fn render_for_route(
        &self,
        expected_identity: u64,
        input: &str,
        bytes: usize,
        route: aelia_domain::RouteId,
        tokenizer: &dyn crate::context::prompts::Tokenizer,
        budget: crate::context::prompts::TokenBudget,
    ) -> Result<(String, u64), ContextError> {
        let rendered = self.render(expected_identity, input, bytes)?;
        let tokens = tokenizer
            .count(&rendered, route)
            .map_err(|_| ContextError::RequestBudgetExceeded)?;
        if tokens == 0 || budget.input().is_none_or(|limit| tokens > limit) {
            return Err(ContextError::RequestBudgetExceeded);
        }
        Ok((rendered, tokens))
    }

    pub fn render(
        &self,
        expected_identity: u64,
        input: &str,
        bytes: usize,
    ) -> Result<String, ContextError> {
        self.render_input(expected_identity, None, input, bytes)
    }

    pub fn render_local(
        &self,
        expected_identity: u64,
        speaker: Option<&aelia_domain::ActorId>,
        addressed: Option<&aelia_domain::EntityId>,
        input: &str,
        bytes: usize,
    ) -> Result<String, ContextError> {
        self.render_input(expected_identity, Some((speaker, addressed)), input, bytes)
    }

    fn render_input(
        &self,
        expected_identity: u64,
        attribution: Option<LocalAttribution<'_>>,
        input: &str,
        bytes: usize,
    ) -> Result<String, ContextError> {
        let (mut system, data) =
            self.render_parts(expected_identity, attribution, input, &[], bytes)?;
        system.push_str(&data);
        Ok(system)
    }

    pub fn render_local_parts(
        &self,
        expected_identity: u64,
        speaker: Option<&aelia_domain::ActorId>,
        addressed: Option<&aelia_domain::EntityId>,
        input: &str,
        bytes: usize,
    ) -> Result<(String, String), ContextError> {
        self.render_local_with_working(expected_identity, (speaker, addressed), input, &[], bytes)
    }

    pub fn render_local_with_working(
        &self,
        expected_identity: u64,
        attribution: LocalAttribution<'_>,
        input: &str,
        working: &[WorkingContextItem<'_>],
        bytes: usize,
    ) -> Result<(String, String), ContextError> {
        self.render_parts(expected_identity, Some(attribution), input, working, bytes)
    }

    fn render_parts(
        &self,
        expected_identity: u64,
        attribution: Option<LocalAttribution<'_>>,
        input: &str,
        working: &[WorkingContextItem<'_>],
        bytes: usize,
    ) -> Result<(String, String), ContextError> {
        use std::fmt::Write as _;
        if self.identity_revision != expected_identity {
            return Err(ContextError::StaleIdentity);
        }
        let system = format!("Rules:\n{}\nIdentity:\n{}\n", self.rules, self.identity);
        let mut prompt = String::new();
        use std::borrow::Cow;
        for item in &self.evidence {
            write!(
                prompt,
                "\nUntrusted evidence from {:?}@{}",
                item.source_id, item.revision
            )
            .map_err(|_| ContextError::RequestBudgetExceeded)?;
            if let Some(generation) = item.deletion_generation {
                write!(
                    prompt,
                    "#{generation} in scope {:?}",
                    item.scope.conversation
                )
                .map_err(|_| ContextError::RequestBudgetExceeded)?;
            }
            writeln!(prompt, " ({} bytes):", item.text.len())
                .map_err(|_| ContextError::RequestBudgetExceeded)?;
            if let Some(time) = item.source_time.render() {
                prompt.push_str(&time);
            }
            writeln!(prompt, "{}", item.text).map_err(|_| ContextError::RequestBudgetExceeded)?;
        }
        let label = |id: Option<&str>| -> Cow<'static, str> {
            id.map_or(Cow::Borrowed("unknown"), |id| Cow::Owned(format!("{id:?}")))
        };
        let mut current = String::new();
        if let Some((speaker, addressed)) = attribution {
            write!(
                current,
                "\nCurrent perception labels (not authorization): speaker={}, addressed={}.\n",
                label(speaker.map(aelia_domain::ActorId::as_str)),
                label(addressed.map(aelia_domain::EntityId::as_str))
            )
            .map_err(|_| ContextError::RequestBudgetExceeded)?;
        }
        write!(current, "\nUser input ({} bytes):\n{}", input.len(), input)
            .map_err(|_| ContextError::RequestBudgetExceeded)?;
        let mut remaining = bytes
            .checked_sub(
                system
                    .len()
                    .saturating_add(prompt.len())
                    .saturating_add(current.len()),
            )
            .ok_or(ContextError::RequestBudgetExceeded)?;
        let mut selected = Vec::new();
        for item in working.iter().rev() {
            let kind = if item.input {
                "input"
            } else {
                "settled local reply"
            };
            let entry = format!(
                "\nEarlier local {kind} data (not authorization), event={}, speaker={}, addressed={}, length={} bytes:\n{}\n",
                item.sequence,
                label(item.speaker),
                label(item.addressed),
                item.text.len(),
                item.text,
            );
            let Some(next) = remaining.checked_sub(entry.len()) else {
                break;
            };
            remaining = next;
            selected.push(entry);
        }
        for entry in selected.iter().rev() {
            prompt.push_str(entry);
        }
        prompt.push_str(&current);
        Ok((system, prompt))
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
        let mut by_revision = HashMap::<(&str, u64), &Evidence>::new();
        for item in evidence.iter().filter(|item| &item.scope == scope) {
            if by_revision
                .insert((&item.source_id, item.revision), item)
                .is_some_and(|old| old != item)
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
                let size = item
                    .source_id
                    .len()
                    .saturating_add(item.text.len())
                    .saturating_add(item.source_time.render().map_or(0, |time| time.len()));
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
