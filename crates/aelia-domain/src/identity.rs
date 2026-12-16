use crate::EntityId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PersonaField {
    Entity,
    Anchor,
    FocusInterest,
    ReplyStyle,
    QuietPreference,
}

impl PersonaField {
    pub const fn key(self) -> &'static str {
        match self {
            Self::Entity => "entity",
            Self::Anchor => "anchor",
            Self::FocusInterest => "focus_interest",
            Self::ReplyStyle => "reply_style",
            Self::QuietPreference => "quiet_preference",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldClass {
    Immutable,
    Protected,
    Mutable {
        max_bytes: usize,
        window_ms: u64,
        max_changes: u16,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersonaRevisionProposal {
    pub base_revision: u64,
    pub field: PersonaField,
    pub value: String,
    pub evidence: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PersonaReview {
    PendingReview,
    Unchanged,
    Applied { revision: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentityProjection {
    pub entity: EntityId,
    pub revision: u64,
    pub tone: String,
    pub fields: Vec<(String, String)>,
}

impl IdentityProjection {
    pub fn render(&self) -> String {
        let mut projection = format!("Entity: {}. Tone: {}.", self.entity.as_str(), self.tone);
        use std::fmt::Write as _;
        for (field, value) in &self.fields {
            let _ = write!(projection, "\n{field}: {value}");
        }
        projection
    }
}
