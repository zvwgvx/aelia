use aelia_domain::EntityId;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tone {
    Neutral,
    Warm,
    Formal,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PersonaEdit {
    Tone(Tone),
    ProtectedIdentity,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Proposal {
    pub base_revision: u64,
    pub edit: PersonaEdit,
    pub evidence: Option<u64>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProposalError {
    StaleRevision,
    OwnerApprovalRequired,
    MissingEvidence,
    Cooldown,
    RevisionExhausted,
    InvalidField,
    ImmutableField,
    BudgetExceeded,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IdentitySnapshot {
    entity: EntityId,
    revision: u64,
    tone: Tone,
    last_change: Option<u64>,
}

impl IdentitySnapshot {
    pub fn new(entity: EntityId) -> Self {
        Self {
            entity,
            revision: 1,
            tone: Tone::Neutral,
            last_change: None,
        }
    }
    pub fn from_persisted(
        entity: EntityId,
        revision: u64,
        tone: Tone,
        last_change: Option<u64>,
    ) -> Option<Self> {
        if revision == 0
            || (revision == 1) != last_change.is_none()
            || (revision == 1 && tone != Tone::Neutral)
        {
            return None;
        }
        Some(Self {
            entity,
            revision,
            tone,
            last_change,
        })
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn entity(&self) -> &EntityId {
        &self.entity
    }
    pub fn tone(&self) -> Tone {
        self.tone
    }
}

pub fn field_class(field: aelia_domain::PersonaField) -> aelia_domain::FieldClass {
    use aelia_domain::{FieldClass, PersonaField};
    match field {
        PersonaField::Entity => FieldClass::Immutable,
        PersonaField::Anchor => FieldClass::Protected,
        PersonaField::FocusInterest => FieldClass::Mutable {
            max_bytes: 64,
            window_ms: 86_400_000,
            max_changes: 2,
        },
        PersonaField::ReplyStyle | PersonaField::QuietPreference => FieldClass::Mutable {
            max_bytes: 16,
            window_ms: 3_600_000,
            max_changes: 2,
        },
    }
}

pub fn valid_field_value(field: aelia_domain::PersonaField, value: &str) -> bool {
    use aelia_domain::PersonaField;
    match field {
        PersonaField::ReplyStyle => matches!(value, "brief" | "balanced" | "detailed"),
        PersonaField::QuietPreference => matches!(value, "normal" | "quiet"),
        PersonaField::FocusInterest => {
            !value.trim().is_empty()
                && value
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_'))
        }
        _ => false,
    }
}

pub struct IdentityPolicy {
    cooldown_seconds: u64,
}
impl IdentityPolicy {
    pub fn new(cooldown_seconds: u64) -> Self {
        Self { cooldown_seconds }
    }

    /// Evidence references supplied here must have been validated by the caller.
    /// This is pure review; it does not write the canonical identity.
    pub fn review(
        &self,
        current: &IdentitySnapshot,
        request: Proposal,
        now: u64,
    ) -> Result<IdentitySnapshot, ProposalError> {
        if request.base_revision != current.revision {
            return Err(ProposalError::StaleRevision);
        }
        let PersonaEdit::Tone(tone) = request.edit else {
            return Err(ProposalError::OwnerApprovalRequired);
        };
        if current.tone == tone {
            return Ok(current.clone());
        }
        if request.evidence.unwrap_or(0) == 0 {
            return Err(ProposalError::MissingEvidence);
        }
        if current
            .last_change
            .is_some_and(|last| now < last || now - last < self.cooldown_seconds)
        {
            return Err(ProposalError::Cooldown);
        }
        let revision = current
            .revision
            .checked_add(1)
            .ok_or(ProposalError::RevisionExhausted)?;
        Ok(IdentitySnapshot {
            entity: current.entity.clone(),
            revision,
            tone,
            last_change: Some(now),
        })
    }
}
