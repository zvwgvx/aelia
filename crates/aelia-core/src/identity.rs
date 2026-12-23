use aelia_domain::{EntityId, FieldClass, IdentityProjection, PersonaField, RouteId};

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

pub fn field_class(field: PersonaField) -> FieldClass {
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

pub fn valid_field_value(field: PersonaField, value: &str) -> bool {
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

#[derive(Debug, PartialEq, Eq)]
pub enum PersonaProjectionError {
    Stale,
    Invalid,
}

pub struct PersonaView<'a> {
    identity: &'a IdentityProjection,
    tone: &'a str,
    interest: Option<&'a str>,
    reply_style: Option<&'a str>,
    quiet: bool,
}

impl<'a> PersonaView<'a> {
    pub fn at_revision(
        identity: &'a IdentityProjection,
        entity: &EntityId,
        revision: u64,
    ) -> Result<Self, PersonaProjectionError> {
        if revision == 0 || &identity.entity != entity || identity.revision != revision {
            return Err(PersonaProjectionError::Stale);
        }
        let tone = match identity.tone.as_str() {
            "neutral" => "",
            "warm" => "\nTone of the draft: warm.",
            "formal" => "\nTone of the draft: formal.",
            _ => return Err(PersonaProjectionError::Invalid),
        };
        let mut interest = None;
        let mut reply_style = None;
        let mut quiet = None;
        for (key, value) in &identity.fields {
            let field = PersonaField::from_key(key).ok_or(PersonaProjectionError::Invalid)?;
            let FieldClass::Mutable { max_bytes, .. } = field_class(field) else {
                return Err(PersonaProjectionError::Invalid);
            };
            if value.len() > max_bytes || !valid_field_value(field, value) {
                return Err(PersonaProjectionError::Invalid);
            }
            let previous = match (field, value.as_str()) {
                (PersonaField::FocusInterest, value) => interest.replace(value).is_some(),
                (PersonaField::ReplyStyle, "brief") => reply_style
                    .replace("\nDefault reply style: concise, unless the current request needs more detail.")
                    .is_some(),
                (PersonaField::ReplyStyle, "balanced") => reply_style
                    .replace("\nDefault reply style: answer directly with enough detail for the request.")
                    .is_some(),
                (PersonaField::ReplyStyle, "detailed") => reply_style
                    .replace("\nDefault reply style: give the necessary explanation, respecting the requested format.")
                    .is_some(),
                (PersonaField::QuietPreference, value) => quiet.replace(value == "quiet").is_some(),
                _ => return Err(PersonaProjectionError::Invalid),
            };
            if previous {
                return Err(PersonaProjectionError::Invalid);
            }
        }
        Ok(Self {
            identity,
            tone,
            interest,
            reply_style,
            quiet: quiet.unwrap_or(false),
        })
    }

    pub fn prefers_quiet(&self) -> bool {
        self.quiet
    }

    pub fn render_for(&self, route: RouteId) -> Option<String> {
        if route != RouteId::AgentPrimary {
            return None;
        }
        let mut projection = format!("Entity: {:?}.", self.identity.entity.as_str());
        projection.push_str(self.tone);
        if let Some(style) = self.reply_style {
            projection.push_str(style);
        }
        if let Some(interest) = self.interest {
            use std::fmt::Write as _;
            let _ = write!(
                projection,
                "\nDeclared entity interest (context only): {interest:?}. Do not infer an interest of the speaker."
            );
        }
        Some(projection)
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
