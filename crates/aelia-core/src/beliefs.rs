use aelia_domain::{
    BeliefConfidence, BeliefReason, BeliefStatus, BeliefUpdate, BeliefValidity, CommitError,
    Provenance,
};
use std::collections::HashSet;

pub struct PriorBelief<'a> {
    pub status: BeliefStatus,
    pub proposition: Option<&'a str>,
    pub supporting: &'a [Provenance],
    pub contradicting: &'a [Provenance],
    pub validity: BeliefValidity,
    pub reviewed_at_ms: Option<u64>,
}

pub struct ValidatedBelief {
    status: BeliefStatus,
    reason: BeliefReason,
    proposition: Option<String>,
    supporting: Vec<Provenance>,
    contradicting: Vec<Provenance>,
    validity: BeliefValidity,
}

pub fn validate_update(
    previous: Option<PriorBelief<'_>>,
    update: BeliefUpdate,
    now_ms: u64,
    max_bytes: usize,
    reflection: bool,
) -> Result<ValidatedBelief, CommitError> {
    if previous
        .as_ref()
        .and_then(|prior| prior.reviewed_at_ms)
        .is_some_and(|at| now_ms < at)
    {
        return Err(CommitError::InvalidInput);
    }
    let result = match update {
        BeliefUpdate::Adopt {
            proposition,
            supporting,
            validity,
        } => {
            if proposition.trim().is_empty()
                || proposition.len() > max_bytes.min(16_384)
                || supporting.is_empty()
                || (reflection
                    && previous
                        .as_ref()
                        .is_some_and(|prior| prior.status == BeliefStatus::Contested))
                || validity
                    .valid_from_ms
                    .zip(validity.valid_to_ms)
                    .is_some_and(|(from, to)| from >= to)
            {
                return Err(CommitError::InvalidInput);
            }
            ValidatedBelief {
                status: BeliefStatus::Adopted,
                reason: if reflection {
                    BeliefReason::Reflection
                } else {
                    BeliefReason::Reviewed
                },
                proposition: Some(proposition),
                supporting,
                contradicting: Vec::new(),
                validity,
            }
        }
        BeliefUpdate::Contest { contradicting } if !reflection => {
            let prior = previous
                .filter(|prior| prior.status == BeliefStatus::Adopted)
                .ok_or(CommitError::InvalidInput)?;
            let proposition = prior
                .proposition
                .filter(|text| text.len() <= max_bytes.min(16_384))
                .ok_or(CommitError::InvalidInput)?;
            if contradicting.is_empty() {
                return Err(CommitError::InvalidInput);
            }
            ValidatedBelief {
                status: BeliefStatus::Contested,
                reason: BeliefReason::ContradictoryReports,
                proposition: Some(proposition.to_owned()),
                supporting: prior.supporting.to_vec(),
                contradicting,
                validity: prior.validity,
            }
        }
        BeliefUpdate::Retract if !reflection => {
            let prior = previous
                .filter(|prior| prior.status != BeliefStatus::Retracted)
                .ok_or(CommitError::InvalidInput)?;
            ValidatedBelief {
                status: BeliefStatus::Retracted,
                reason: BeliefReason::Withdrawn,
                proposition: None,
                supporting: prior.supporting.to_vec(),
                contradicting: prior.contradicting.to_vec(),
                validity: prior.validity,
            }
        }
        _ => return Err(CommitError::InvalidInput),
    };
    let mut dependencies = result.supporting.iter().chain(&result.contradicting);
    let mut seen = HashSet::new();
    if result.supporting.len() + result.contradicting.len() > 64
        || dependencies.any(|source| {
            source.source_revision == 0
                || source.source_id.is_empty()
                || source.source_id.len() > 160
                || !seen.insert(source.source_id.as_str())
        })
    {
        return Err(CommitError::InvalidInput);
    }
    Ok(result)
}

impl ValidatedBelief {
    pub fn status(&self) -> BeliefStatus {
        self.status
    }
    pub fn reason(&self) -> BeliefReason {
        self.reason
    }
    pub fn proposition(&self) -> Option<&str> {
        self.proposition.as_deref()
    }
    pub fn supporting(&self) -> &[Provenance] {
        &self.supporting
    }
    pub fn contradicting(&self) -> &[Provenance] {
        &self.contradicting
    }
    pub fn validity(&self) -> BeliefValidity {
        self.validity
    }
}

pub fn confidence(status: BeliefStatus, reason: BeliefReason) -> BeliefConfidence {
    match (status, reason) {
        (BeliefStatus::Contested, _) => BeliefConfidence::Disputed,
        (BeliefStatus::Adopted, BeliefReason::Reflection | BeliefReason::Reviewed) => {
            BeliefConfidence::Provisional
        }
        _ => BeliefConfidence::Unknown,
    }
}
