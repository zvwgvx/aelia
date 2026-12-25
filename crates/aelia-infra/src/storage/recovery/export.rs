use crate::storage::{
    SqliteStore,
    canonical::social::scope_event,
    memory::beliefs::{
        BeliefRevision, IMPORT_INVALIDATED, append_belief_event, canonical_belief_source,
        ensure_current_projection, read_belief, read_revision,
    },
    memory::outbox,
    perception::ingress::{db_error, signed},
    perception::participation::append_event,
    pressure::WRITE_HEADROOM_BYTES,
};
use aelia_domain::{
    BeliefReview, BeliefStatus, CommitError, ConversationScope, EntityId, MemoryBinding,
    MemorySourceTime, Platform, Provenance, valid_perception_id,
};
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, named_params, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

const FORMAT_VERSION: u64 = 1;
const HISTORY_FORMAT: u64 = 2;
const SCOPED_HISTORY_FORMAT: u64 = 3;
const MAX_ROWS: usize = 1_024;
const MAX_BYTES: usize = 8 * 1024 * 1024;

macro_rules! exact_scope {
    () => {
        "e.visibility=:visibility AND e.conversation_platform IS :platform
         AND e.conversation_account IS :account AND e.conversation_kind IS :kind
         AND e.conversation_id IS :conversation AND e.conversation_thread IS :thread"
    };
}

macro_rules! scope_parameters {
    ($scope:ident, $($key:literal: $value:expr),+ $(,)?) => {
        named_params![
            ":visibility": if $scope.is_some() { "private" } else { "local" },
            ":platform": $scope.map(|s| s.platform.as_str()),
            ":account": $scope.map(|s| s.account.as_str()),
            ":kind": $scope.map(|s| s.kind.as_str()),
            ":conversation": $scope.map(|s| s.conversation.as_str()),
            ":thread": $scope.and_then(|s| s.thread.as_deref()),
            $($key: $value),+
        ]
    };
}

type EncodedSource = (String, u64, u64, String);
type EncodedScopedSource = (String, u64, u64, String, SourceMetadata);
type EncodedBelief = (String, u64, String, Vec<Provenance>);
type EncodedRevision = (
    String,
    u64,
    u64,
    BeliefStatus,
    Option<String>,
    Vec<Provenance>,
    Vec<Provenance>,
    BeliefReview,
);

pub struct ExportPackage {
    schema_version: u64,
    lineage: String,
    entity: EntityId,
    binding: MemoryBinding,
    sequence: u64,
    sources: Vec<UserExperience>,
    beliefs: Vec<PortableBelief>,
    history: Vec<(String, PortableRevision)>,
}

struct UserExperience {
    source_id: String,
    source_revision: u64,
    origin_sequence: u64,
    text: String,
    metadata: Option<SourceMetadata>,
}

impl UserExperience {
    fn encode(&self) -> Value {
        let Self {
            source_id,
            source_revision,
            origin_sequence,
            text,
            metadata,
        } = self;
        match metadata {
            Some(metadata) => {
                serde_json::json!([source_id, source_revision, origin_sequence, text, metadata])
            }
            None => serde_json::json!([source_id, source_revision, origin_sequence, text]),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceMetadata {
    time: MemorySourceTime,
    source_kind: Option<String>,
    verification: Option<String>,
    origin_ref: Option<String>,
}

impl SourceMetadata {
    fn read(row: &Row<'_>, start: usize) -> rusqlite::Result<Self> {
        let time = |index| {
            row.get::<_, Option<i64>>(index)?
                .map(|value| {
                    u64::try_from(value)
                        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
                })
                .transpose()
        };
        Ok(Self {
            time: MemorySourceTime {
                occurred_at_ms: time(start)?,
                observed_at_ms: time(start + 1)?,
                recorded_at_ms: time(start + 2)?,
            },
            source_kind: row.get(start + 3)?,
            verification: row.get(start + 4)?,
            origin_ref: row.get(start + 5)?,
        })
    }
}

struct PortableBelief {
    id: String,
    revision: u64,
    claim: String,
    evidence: Vec<Provenance>,
}

#[derive(PartialEq, Eq)]
struct PortableRevision {
    origin_sequence: u64,
    revision: u64,
    status: BeliefStatus,
    proposition: Option<String>,
    supporting: Vec<Provenance>,
    contradicting: Vec<Provenance>,
    review: BeliefReview,
}

impl PortableRevision {
    fn from_canonical(row: BeliefRevision, origin_sequence: u64) -> Self {
        Self {
            origin_sequence,
            revision: row.revision,
            status: row.status,
            proposition: row.proposition,
            supporting: row.supporting,
            contradicting: row.contradicting,
            review: BeliefReview {
                reason: row.reason,
                reviewed_at_ms: row.reviewed_at_ms,
                validity: row.validity,
                confidence: row.confidence,
                confidence_method: row.confidence_method,
            },
        }
    }

    fn dependencies(&self) -> impl Iterator<Item = &Provenance> {
        self.supporting.iter().chain(&self.contradicting)
    }

    fn active_claim(&self) -> &str {
        if self.status == BeliefStatus::Adopted {
            self.proposition.as_deref().unwrap_or_default()
        } else {
            ""
        }
    }

    fn encode(&self, id: &str) -> Value {
        serde_json::json!([
            id,
            self.revision,
            self.origin_sequence,
            self.status,
            self.proposition,
            self.supporting,
            self.contradicting,
            self.review
        ])
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ImportReport {
    pub experiences: usize,
    pub beliefs: usize,
    pub suppressed: usize,
    pub duplicates: usize,
}

impl ExportPackage {
    pub const MAX_ENCODED_BYTES: usize = MAX_BYTES;

    pub fn to_json(&self) -> Result<Vec<u8>, CommitError> {
        let sources = self
            .sources
            .iter()
            .map(UserExperience::encode)
            .collect::<Vec<_>>();
        let beliefs = self
            .beliefs
            .iter()
            .map(|b| serde_json::json!([b.id, b.revision, b.claim, b.evidence,]))
            .collect::<Vec<_>>();
        let mut value = serde_json::json!({
            "version": self.schema_version, "lineage": self.lineage,
            "entity": self.entity, "binding": self.binding, "sequence": self.sequence,
            "sources":sources, "beliefs":beliefs,
        });
        if self.schema_version != FORMAT_VERSION {
            value["history"] =
                Value::Array(self.history.iter().map(|(id, r)| r.encode(id)).collect());
        }
        let bytes = serde_json::to_vec(&value).map_err(|_| CommitError::InvalidInput)?;
        if bytes.len() > MAX_BYTES {
            return Err(CommitError::InvalidInput);
        }
        Ok(bytes)
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, CommitError> {
        if bytes.len() > MAX_BYTES {
            return Err(CommitError::InvalidInput);
        }
        let invalid = |_| CommitError::InvalidInput;
        let mut value: Value = serde_json::from_slice(bytes).map_err(invalid)?;
        if !value.is_object() {
            return Err(CommitError::InvalidInput);
        }
        let schema_version = number(&value, "version")?;
        let history: Vec<EncodedRevision> = match schema_version {
            FORMAT_VERSION if value.get("history").is_none() => Vec::new(),
            HISTORY_FORMAT | SCOPED_HISTORY_FORMAT => {
                serde_json::from_value(value["history"].take()).map_err(invalid)?
            }
            _ => return Err(CommitError::InvalidInput),
        };
        let lineage = value["lineage"]
            .as_str()
            .ok_or(CommitError::InvalidInput)?
            .to_owned();
        let entity = serde_json::from_value(value["entity"].take()).map_err(invalid)?;
        let binding = serde_json::from_value(value["binding"].take()).map_err(invalid)?;
        let sources = value["sources"].take();
        let sources = if schema_version == SCOPED_HISTORY_FORMAT {
            serde_json::from_value::<Vec<EncodedScopedSource>>(sources)
                .map_err(invalid)?
                .into_iter()
                .map(
                    |(source_id, source_revision, origin_sequence, text, metadata)| {
                        UserExperience {
                            source_id,
                            source_revision,
                            origin_sequence,
                            text,
                            metadata: Some(metadata),
                        }
                    },
                )
                .collect()
        } else {
            serde_json::from_value::<Vec<EncodedSource>>(sources)
                .map_err(invalid)?
                .into_iter()
                .map(
                    |(source_id, source_revision, origin_sequence, text)| UserExperience {
                        source_id,
                        source_revision,
                        origin_sequence,
                        text,
                        metadata: None,
                    },
                )
                .collect()
        };
        let beliefs: Vec<EncodedBelief> =
            serde_json::from_value(value["beliefs"].take()).map_err(invalid)?;
        if schema_version != FORMAT_VERSION {
            let mut fields = value.as_object().ok_or(CommitError::InvalidInput)?.keys();
            if fields.any(|key| {
                !matches!(
                    key.as_str(),
                    "version"
                        | "lineage"
                        | "entity"
                        | "binding"
                        | "sequence"
                        | "sources"
                        | "beliefs"
                        | "history"
                )
            }) {
                return Err(CommitError::InvalidInput);
            }
        }
        let package = Self {
            schema_version,
            lineage,
            entity,
            binding,
            sequence: number(&value, "sequence")?,
            sources,
            beliefs: beliefs
                .into_iter()
                .map(|(id, revision, claim, evidence)| PortableBelief {
                    id,
                    revision,
                    claim,
                    evidence,
                })
                .collect(),
            history: history
                .into_iter()
                .map(
                    |(
                        id,
                        revision,
                        origin_sequence,
                        status,
                        proposition,
                        supporting,
                        contradicting,
                        review,
                    )| {
                        (
                            id,
                            PortableRevision {
                                revision,
                                origin_sequence,
                                status,
                                proposition,
                                supporting,
                                contradicting,
                                review,
                            },
                        )
                    },
                )
                .collect(),
        };
        package.validate()?;
        Ok(package)
    }

    pub fn binding(&self) -> &MemoryBinding {
        &self.binding
    }

    fn validate(&self) -> Result<(), CommitError> {
        let scoped = self.schema_version == SCOPED_HISTORY_FORMAT;
        if !matches!(
            self.schema_version,
            FORMAT_VERSION | HISTORY_FORMAT | SCOPED_HISTORY_FORMAT
        ) || (self.schema_version == FORMAT_VERSION && !self.history.is_empty())
            || (self.schema_version != FORMAT_VERSION && !self.beliefs.is_empty())
            || !valid_lineage(&self.lineage)
            || !valid_perception_id(self.entity.as_str())
            || !self.binding.is_valid()
            || !portable_scope(&self.binding, self.schema_version)
            || self.sources.len() > MAX_ROWS
            || self.beliefs.len() > MAX_ROWS
            || self.history.len() > MAX_ROWS
        {
            return Err(CommitError::InvalidInput);
        }
        let mut sources = HashMap::new();
        for s in &self.sources {
            if !valid_perception_id(&s.source_id)
                || s.source_revision == 0
                || s.origin_sequence == 0
                || s.origin_sequence > self.sequence
                || s.text.trim().is_empty()
                || s.text.len() > 64_000
                || s.metadata.is_some() != scoped
                || sources
                    .insert(s.source_id.as_str(), s.source_revision)
                    .is_some()
            {
                return Err(CommitError::InvalidInput);
            }
        }
        let mut beliefs = HashSet::new();
        for b in &self.beliefs {
            if !valid_perception_id(&b.id)
                || b.revision == 0
                || b.claim.trim().is_empty()
                || b.claim.len() > 16_384
                || b.evidence.is_empty()
                || b.evidence.len() > 64
                || !beliefs.insert(b.id.as_str())
                || b.evidence.iter().any(|item| {
                    item.scope != self.binding.bank
                        || item.deletion_generation != 0
                        || !sources.contains_key(item.source_id.as_str())
                })
            {
                return Err(CommitError::InvalidInput);
            }
        }
        let mut prior = None;
        for (id, row) in &self.history {
            let key = (id.as_str(), row.revision);
            let mut dependencies = HashSet::new();
            if !valid_perception_id(id)
                || row.revision == 0
                || row.origin_sequence == 0
                || row.origin_sequence > self.sequence
                || prior.is_some_and(|previous| previous >= key)
                || row.supporting.is_empty()
                || row.supporting.len() + row.contradicting.len() > 64
                || row.proposition.as_ref().is_some_and(|text| {
                    row.status == BeliefStatus::Retracted
                        || text.trim().is_empty()
                        || text.len() > 16_384
                })
                || (row.status == BeliefStatus::Adopted && !row.contradicting.is_empty())
                || (row.status == BeliefStatus::Contested && row.contradicting.is_empty())
                || row.dependencies().any(|item| {
                    !valid_perception_id(&item.source_id)
                        || item.source_revision == 0
                        || item.scope != self.binding.bank
                        || item.deletion_generation != 0
                        || !dependencies.insert(item.source_id.as_str())
                        || (row.proposition.is_some()
                            && sources.get(item.source_id.as_str()) != Some(&item.source_revision))
                })
            {
                return Err(CommitError::InvalidInput);
            }
            prior = Some(key);
        }
        Ok(())
    }
}

fn portable_scope(binding: &MemoryBinding, version: u64) -> bool {
    match (&binding.conversation, version) {
        (None, FORMAT_VERSION | HISTORY_FORMAT) => true,
        (Some(scope), SCOPED_HISTORY_FORMAT) => scope.platform == Platform::LocalChat,
        _ => false,
    }
}

impl SqliteStore {
    pub fn export_memory(&self, binding: &MemoryBinding) -> Result<ExportPackage, CommitError> {
        self.export_portable_memory(binding, FORMAT_VERSION)
    }

    pub fn export_memory_history(
        &self,
        binding: &MemoryBinding,
    ) -> Result<ExportPackage, CommitError> {
        let version = if binding.conversation.is_some() {
            SCOPED_HISTORY_FORMAT
        } else {
            HISTORY_FORMAT
        };
        self.export_portable_memory(binding, version)
    }

    fn export_portable_memory(
        &self,
        binding: &MemoryBinding,
        schema_version: u64,
    ) -> Result<ExportPackage, CommitError> {
        if !self.conn.is_autocommit() {
            return Err(CommitError::Busy);
        }
        outbox::validate_binding(&self.conn, binding)?;
        if !portable_scope(binding, schema_version) {
            return Err(CommitError::InvalidInput);
        }
        let (lineage, sequence) = ledger_head(&self.conn)?;
        if has_imported_history(&self.conn)? {
            return Err(CommitError::InvalidInput);
        }
        let mut remaining = MAX_BYTES;
        let mut sources = Vec::new();
        {
            let mut statement = self.conn.prepare(concat!("SELECT e.event_id,
                coalesce(NULLIF(o.source_revision,0),e.sequence),e.sequence,e.approved_text,
                e.occurred_at,e.observed_at,e.ingested_at_ms,e.source_kind,e.verification,e.provenance_ref
                FROM events e LEFT JOIN outbox o ON e.sequence=o.source_sequence AND o.destination='memory'
                WHERE e.memory_eligible=1 AND e.approved_text IS NOT NULL
                  AND ", exact_scope!(), "
                  AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=e.sequence)
                ORDER BY e.sequence LIMIT :limit")).map_err(db_error)?;
            let scope = binding.conversation.as_ref();
            let mut rows = statement
                .query(scope_parameters!(scope, ":limit": (MAX_ROWS + 1) as i64))
                .map_err(db_error)?;
            while let Some(row) = rows.next().map_err(db_error)? {
                if sources.len() == MAX_ROWS {
                    return Err(CommitError::InvalidInput);
                }
                let source = UserExperience {
                    source_id: row.get(0).map_err(db_error)?,
                    source_revision: unsigned(row.get(1).map_err(db_error)?)?,
                    origin_sequence: unsigned(row.get(2).map_err(db_error)?)?,
                    text: row.get(3).map_err(db_error)?,
                    metadata: scope
                        .map(|_| SourceMetadata::read(row, 4))
                        .transpose()
                        .map_err(db_error)?,
                };
                let bytes =
                    serde_json::to_vec(&source.encode()).map_err(|_| CommitError::Unavailable)?;
                remaining = remaining
                    .checked_sub(bytes.len())
                    .ok_or(CommitError::InvalidInput)?;
                sources.push(source);
            }
        }
        if schema_version != FORMAT_VERSION {
            let history = load_history(&self.conn, binding, &mut remaining)?;
            let package = ExportPackage {
                schema_version,
                lineage,
                entity: self.entity.clone(),
                binding: binding.clone(),
                sequence,
                sources,
                beliefs: Vec::new(),
                history,
            };
            package.validate()?;
            return Ok(package);
        }
        let ids: HashSet<_> = sources
            .iter()
            .map(|s| (s.source_id.as_str(), s.source_revision))
            .collect();
        let mut beliefs = Vec::new();
        let mut statement = self
            .conn
            .prepare(
                "SELECT belief_id FROM adopted_beliefs
             WHERE bank=?1 AND bank_revision=?2 AND claim<>'' ORDER BY belief_id LIMIT ?3",
            )
            .map_err(db_error)?;
        let mut rows = statement
            .query(params![
                binding.bank,
                signed(binding.revision)?,
                signed((MAX_ROWS + 1) as u64)?
            ])
            .map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            let id: String = row.get(0).map_err(db_error)?;
            let belief = read_belief(&self.conn, binding, &id)?.ok_or(CommitError::Unavailable)?;
            let mut current = true;
            for item in &belief.evidence {
                if !ids.contains(&(item.source_id.as_str(), item.source_revision))
                    || !canonical_belief_source(&self.conn, binding, item)?
                {
                    current = false;
                    break;
                }
            }
            if !current {
                continue;
            }
            remaining = remaining
                .checked_sub(
                    id.len().saturating_add(belief.claim.len()).saturating_add(
                        serde_json::to_vec(&belief.evidence)
                            .map_err(|_| CommitError::Unavailable)?
                            .len(),
                    ),
                )
                .ok_or(CommitError::InvalidInput)?;
            beliefs.push(PortableBelief {
                id,
                revision: belief.revision,
                claim: belief.claim,
                evidence: belief.evidence,
            });
        }
        let package = ExportPackage {
            schema_version: FORMAT_VERSION,
            lineage,
            entity: self.entity.clone(),
            binding: binding.clone(),
            sequence,
            sources,
            beliefs,
            history: Vec::new(),
        };
        package.validate()?;
        Ok(package)
    }

    pub fn import_memory(
        &mut self,
        package: &ExportPackage,
        authority: &SqliteStore,
    ) -> Result<ImportReport, CommitError> {
        if self.entity != package.entity || self.entity != authority.entity {
            return Err(CommitError::EntityMismatch);
        }
        if !authority.conn.is_autocommit() {
            return Err(CommitError::InvalidInput);
        }
        if !self.conn.is_autocommit() {
            return Err(CommitError::Busy);
        }
        let (lineage, through) = ledger_head(&authority.conn)?;
        if package.lineage != lineage || has_imported_history(&authority.conn)? {
            return Err(CommitError::InvalidInput);
        }
        {
            let tx =
                rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
                    .map_err(db_error)?;
            if reconcile_prior_imports(&tx, &self.entity, &authority.conn, &lineage)? {
                self.check_reconciliation_claim()?;
            }
            tx.commit().map_err(db_error)?;
        }
        {
            let tx =
                rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
                    .map_err(db_error)?;
            if reconcile_imported_adoptions(&tx, &self.entity, &authority.conn, &lineage)? {
                self.check_reconciliation_claim()?;
            }
            tx.commit().map_err(db_error)?;
        }
        package.validate()?;
        if package.sequence > through {
            return Err(CommitError::InvalidInput);
        }
        outbox::validate_binding(&authority.conn, &package.binding)?;
        let tombstones = current_tombstones(&authority.conn, package)?;
        let history = if package.schema_version != FORMAT_VERSION {
            checked_history(&authority.conn, package, &tombstones)?
        } else {
            Vec::new()
        };
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(db_error)?;
        crate::storage::perception::ingress::ensure_unpaused(&tx)?;
        outbox::validate_binding(&tx, &package.binding)?;
        let write_bytes = if self.pressure.is_some() {
            WRITE_HEADROOM_BYTES
                .saturating_add(package.to_json()?.len() as u64)
                .saturating_add(
                    4096 * (package.sources.len() + package.beliefs.len() + history.len()) as u64,
                )
        } else {
            0
        };
        let mut report = ImportReport::default();
        for source in &package.sources {
            if tombstones.contains(&source.source_id) {
                suppress_imported_copy(&tx, package, source)?;
                report.suppressed += 1;
                continue;
            }
            if import_source(&tx, package, source, || self.admit_storage(2, write_bytes))? {
                report.experiences += 1;
            } else {
                report.duplicates += 1;
            }
        }
        for belief in &package.beliefs {
            if belief
                .evidence
                .iter()
                .any(|item| tombstones.contains(&item.source_id))
            {
                report.suppressed += 1;
                continue;
            }
            let current = read_belief(&authority.conn, &package.binding, &belief.id)?;
            if current.is_none_or(|row| {
                row.revision != belief.revision
                    || row.claim != belief.claim
                    || row.evidence != belief.evidence
            }) {
                return Err(CommitError::IdempotencyConflict);
            }
            for item in &belief.evidence {
                if !canonical_belief_source(&tx, &package.binding, item)? {
                    return Err(CommitError::IdempotencyConflict);
                }
            }
            if import_belief(&tx, package, belief, || self.admit_storage(3, write_bytes))? {
                report.beliefs += 1;
            } else {
                report.duplicates += 1;
            }
        }
        for (id, row, redacted) in history {
            if import_revision(&tx, package, id, &row, |records| {
                self.admit_storage(records, write_bytes)
            })? {
                report.beliefs += 1;
            } else if !redacted {
                report.duplicates += 1;
            }
            report.suppressed += usize::from(redacted);
        }
        if report.experiences != 0 || report.beliefs != 0 {
            self.check_storage_commit(write_bytes)?;
        }
        tx.commit().map_err(db_error)?;
        Ok(report)
    }
}

fn load_history(
    conn: &Connection,
    binding: &MemoryBinding,
    remaining: &mut usize,
) -> Result<Vec<(String, PortableRevision)>, CommitError> {
    let mut statement = conn
        .prepare(
            "SELECT b.belief_id,r.revision FROM adopted_beliefs b
         LEFT JOIN belief_revisions r ON r.belief_id=b.belief_id AND r.bank_revision=b.bank_revision
         WHERE b.bank=?1 AND b.bank_revision=?2 ORDER BY b.belief_id,r.revision LIMIT ?3",
        )
        .map_err(db_error)?;
    let mut rows = statement
        .query(params![
            binding.bank,
            signed(binding.revision)?,
            (MAX_ROWS + 1) as i64
        ])
        .map_err(db_error)?;
    let mut result: Vec<(String, PortableRevision)> = Vec::new();
    while let Some(row) = rows.next().map_err(db_error)? {
        if result.len() == MAX_ROWS {
            return Err(CommitError::InvalidInput);
        }
        let id: String = row.get(0).map_err(db_error)?;
        if result.last().is_none_or(|(prior, _)| prior != &id) {
            ensure_current_projection(conn, &id)?;
        }
        let revision = unsigned(row.get(1).map_err(db_error)?)?;
        let canonical =
            origin_revision(conn, binding, &id, revision)?.ok_or(CommitError::Unavailable)?;
        let bytes =
            serde_json::to_vec(&canonical.encode(&id)).map_err(|_| CommitError::Unavailable)?;
        *remaining = remaining
            .checked_sub(bytes.len())
            .ok_or(CommitError::InvalidInput)?;
        result.push((id, canonical));
    }
    Ok(result)
}

fn origin_revision(
    conn: &Connection,
    binding: &MemoryBinding,
    id: &str,
    revision: u64,
) -> Result<Option<PortableRevision>, CommitError> {
    let Some(row) = read_revision(conn, &binding.bank, id, revision)? else {
        return Ok(None);
    };
    if row.bank_revision != binding.revision {
        return Ok(None);
    }
    let kind = match row.status {
        BeliefStatus::Adopted => "belief.adopted",
        BeliefStatus::Contested => "belief.contested",
        BeliefStatus::Retracted => "belief.retracted",
    };
    let scope = binding.conversation.as_ref();
    let valid: bool = conn.query_row(
        concat!("SELECT EXISTS(SELECT 1 FROM events e JOIN canonical_head h ON h.singleton=1
           WHERE e.sequence=:sequence AND e.sequence<=h.sequence AND e.kind=:event_kind
             AND e.entity_id=h.entity_id AND e.content_history=1 AND ", exact_scope!(), "
             AND e.approved_text IS NULL AND e.payload_json IS NULL AND e.portable_origin_lineage IS NULL
             AND (e.provenance_ref=:id OR (:legacy AND e.provenance_ref IS NULL)))"),
        scope_parameters!(scope, ":sequence": signed(row.event_sequence)?, ":event_kind": kind,
            ":id": id, ":legacy": row.reason == aelia_domain::BeliefReason::Legacy),
        |r| r.get(0),
    ).map_err(db_error)?;
    if !valid {
        return Err(CommitError::Unavailable);
    }
    let sequence = row.event_sequence;
    Ok(Some(PortableRevision::from_canonical(row, sequence)))
}

fn current_history_tip(
    conn: &Connection,
    binding: &MemoryBinding,
    id: &str,
) -> Result<Option<u64>, CommitError> {
    let tip = conn.query_row("SELECT revision FROM adopted_beliefs WHERE belief_id=?1 AND bank=?2 AND bank_revision=?3",
        params![id, binding.bank, signed(binding.revision)?], |r| crate::storage::sqlite::nonnegative(r,0))
        .optional().map_err(db_error)?;
    if tip.is_some() {
        ensure_current_projection(conn, id)?;
    }
    Ok(tip)
}

fn checked_history<'a>(
    origin: &Connection,
    package: &'a ExportPackage,
    tombstones: &HashSet<String>,
) -> Result<Vec<(&'a str, PortableRevision, bool)>, CommitError> {
    let mut result = Vec::with_capacity(package.history.len());
    let mut prior = None;
    let mut tip = 0;
    let mut expected = Vec::new().into_iter();
    for (id, row) in &package.history {
        if prior != Some(id.as_str()) {
            if expected.next().is_some() {
                return Err(CommitError::IdempotencyConflict);
            }
            tip = current_history_tip(origin, &package.binding, id)?
                .ok_or(CommitError::IdempotencyConflict)?;
            let mut statement = origin
                .prepare_cached(
                    "SELECT revision FROM belief_revisions
                WHERE belief_id=?1 AND bank_revision=?2 ORDER BY revision LIMIT ?3",
                )
                .map_err(db_error)?;
            expected = statement
                .query_map(
                    params![id, signed(package.binding.revision)?, (MAX_ROWS + 1) as i64],
                    |r| crate::storage::sqlite::nonnegative(r, 0),
                )
                .map_err(db_error)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(db_error)?
                .into_iter();
            prior = Some(id.as_str());
        }
        if expected.next() != Some(row.revision) || row.revision > tip {
            return Err(CommitError::IdempotencyConflict);
        }
        let canonical = origin_revision(origin, &package.binding, id, row.revision)?
            .ok_or(CommitError::IdempotencyConflict)?;
        let redacted = row.proposition.is_some()
            && canonical.proposition.is_none()
            && row
                .dependencies()
                .any(|item| tombstones.contains(&item.source_id));
        if row.origin_sequence != canonical.origin_sequence
            || row.status != canonical.status
            || row.supporting != canonical.supporting
            || row.contradicting != canonical.contradicting
            || row.review != canonical.review
            || (!redacted && row.proposition != canonical.proposition)
        {
            return Err(CommitError::IdempotencyConflict);
        }
        if canonical.proposition.is_some()
            && (canonical
                .dependencies()
                .any(|item| tombstones.contains(&item.source_id))
                || !dependencies_current(origin, &package.binding, canonical.dependencies())?)
        {
            return Err(CommitError::IdempotencyConflict);
        }
        result.push((id.as_str(), canonical, redacted));
    }
    if expected.next().is_some() {
        return Err(CommitError::IdempotencyConflict);
    }
    Ok(result)
}

fn reconcile_prior_imports(
    target: &Connection,
    entity: &EntityId,
    source: &Connection,
    lineage: &str,
) -> Result<bool, CommitError> {
    let mut imports = target.prepare_cached(
        "SELECT sequence,portable_source_id,portable_origin_sequence,portable_source_revision,
                visibility,conversation_platform,conversation_account,conversation_kind,conversation_id,conversation_thread
         FROM events WHERE portable_origin_lineage=?1 AND kind='experience.imported'
           AND portable_source_id IS NOT NULL AND approved_text IS NOT NULL ORDER BY sequence",
    ).map_err(db_error)?;
    let mut rows = imports.query([lineage]).map_err(db_error)?;
    let mut statement = source
        .prepare_cached(concat!(
        "SELECT EXISTS(SELECT 1 FROM suppressions s JOIN events e ON e.sequence=s.source_sequence
         LEFT JOIN outbox o ON e.sequence=o.source_sequence AND o.destination='memory'
         WHERE e.sequence=:origin AND e.event_id=:id AND ", exact_scope!(), "
           AND e.portable_source_id IS NULL
           AND coalesce(NULLIF(o.source_revision,0),e.sequence)=:revision)"
    ))
        .map_err(db_error)?;
    let mut suppressed = Vec::new();
    while let Some(row) = rows.next().map_err(db_error)? {
        let sequence: i64 = row.get(0).map_err(db_error)?;
        let id: String = row.get(1).map_err(db_error)?;
        let origin: i64 = row.get(2).map_err(db_error)?;
        let revision: i64 = row.get(3).map_err(db_error)?;
        let scope = event_scope(row, 4).map_err(db_error)?;
        let scope = scope.as_ref();
        if statement
            .query_row(
                scope_parameters!(scope, ":origin": origin, ":id": id, ":revision": revision),
                |r| r.get::<_, bool>(0),
            )
            .map_err(db_error)?
        {
            suppressed.push(sequence);
        }
    }
    for &sequence in &suppressed {
        crate::storage::memory::retention::suppress_in_transaction(target, entity, sequence)?;
    }
    Ok(!suppressed.is_empty())
}

fn event_scope(row: &Row<'_>, start: usize) -> rusqlite::Result<Option<ConversationScope>> {
    let visibility: String = row.get(start)?;
    let platform: Option<String> = row.get(start + 1)?;
    let account: Option<String> = row.get(start + 2)?;
    let kind: Option<String> = row.get(start + 3)?;
    let conversation: Option<String> = row.get(start + 4)?;
    let thread: Option<String> = row.get(start + 5)?;
    match (
        visibility.as_str(),
        platform,
        account,
        kind,
        conversation,
        thread,
    ) {
        ("local", None, None, None, None, None) => Ok(None),
        ("private", Some(platform), Some(account), Some(kind), Some(conversation), thread) => {
            let scope = ConversationScope::new(
                Platform::parse(&platform).ok_or(rusqlite::Error::InvalidQuery)?,
                &account,
                aelia_domain::ConversationKind::parse(&kind)
                    .ok_or(rusqlite::Error::InvalidQuery)?,
                &conversation,
                thread.as_deref(),
            )
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(Some(scope))
        }
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

fn reconcile_imported_adoptions(
    target: &Connection,
    entity: &EntityId,
    origin: &Connection,
    lineage: &str,
) -> Result<bool, CommitError> {
    let mut statement = target.prepare(&format!(
        "SELECT b.belief_id,b.bank,b.bank_revision,b.revision,b.event_sequence,e.portable_origin_sequence,
                e.visibility,e.conversation_platform,e.conversation_account,e.conversation_kind,e.conversation_id,e.conversation_thread,
                b.claim<>'' OR (e.conversation_platform IS NOT NULL AND r.proposition IS NOT NULL)
         FROM adopted_beliefs b JOIN events e ON e.sequence=b.event_sequence
         LEFT JOIN belief_revisions r ON r.belief_id=b.belief_id AND r.revision=b.revision
         WHERE e.kind='belief.imported' AND e.portable_origin_lineage=?1
           AND NOT {IMPORT_INVALIDATED} ORDER BY b.belief_id",
    )).map_err(db_error)?;
    let mut rows = statement.query([lineage]).map_err(db_error)?;
    let mut invalidated = Vec::new();
    while let Some(row) = rows.next().map_err(db_error)? {
        let id: String = row.get(0).map_err(db_error)?;
        let binding = MemoryBinding {
            bank: row.get(1).map_err(db_error)?,
            revision: crate::storage::sqlite::nonnegative(row, 2).map_err(db_error)?,
            conversation: event_scope(row, 6).map_err(db_error)?,
        };
        let revision = crate::storage::sqlite::nonnegative(row, 3).map_err(db_error)?;
        let event_sequence: i64 = row.get(4).map_err(db_error)?;
        let original_sequence: Option<i64> = row.get(5).map_err(db_error)?;
        ensure_current_projection(target, &id)?;
        let needs_reconciliation: bool = row.get(12).map_err(db_error)?;
        if !needs_reconciliation {
            continue;
        }
        let same_binding = match outbox::validate_binding(origin, &binding) {
            Ok(()) => true,
            Err(CommitError::InvalidInput) => false,
            Err(error) => return Err(error),
        };
        let mut eligible = false;
        if same_binding && current_history_tip(origin, &binding, &id)? == Some(revision) {
            let imported = read_revision(target, &binding.bank, &id, revision)?
                .ok_or(CommitError::Unavailable)?;
            if let Some(original_sequence) = original_sequence {
                let original_sequence = unsigned(original_sequence)?;
                if let Some(current) = origin_revision(origin, &binding, &id, revision)? {
                    let same =
                        PortableRevision::from_canonical(imported, original_sequence) == current;
                    eligible =
                        same && dependencies_current(origin, &binding, current.dependencies())?;
                }
            } else if let Some(current) = read_belief(origin, &binding, &id)? {
                eligible = imported.proposition.as_deref() == Some(current.claim.as_str())
                    && imported.supporting == current.evidence
                    && dependencies_current(origin, &binding, current.evidence.iter())?;
            }
        }
        if !eligible {
            invalidated.push((id, binding, event_sequence));
        }
    }
    for (id, binding, event_sequence) in &invalidated {
        let event = append_belief_event(target, entity, binding, "belief.import_invalidated")?;
        target
            .execute(
                "UPDATE events SET content_history=1,provenance_ref=?1,
             causation_id=(SELECT event_id FROM events WHERE sequence=?2),
             portable_source_id='@belief-invalidated:'||?2 WHERE sequence=?3",
                params![id, event_sequence, signed(event)?],
            )
            .map_err(db_error)?;
    }
    Ok(!invalidated.is_empty())
}

fn dependencies_current<'a>(
    conn: &Connection,
    binding: &MemoryBinding,
    dependencies: impl Iterator<Item = &'a Provenance>,
) -> Result<bool, CommitError> {
    for item in dependencies {
        if !canonical_belief_source(conn, binding, item)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn current_tombstones(
    conn: &Connection,
    package: &ExportPackage,
) -> Result<HashSet<String>, CommitError> {
    let mut tombstones = HashSet::new();
    let scope = package.binding.conversation.as_ref();
    let mut statement = conn
        .prepare_cached(concat!(
            "SELECT e.event_id,e.approved_text,
        coalesce(NULLIF(o.source_revision,0),e.sequence),s.source_sequence IS NOT NULL,
        e.occurred_at,e.observed_at,e.ingested_at_ms,e.source_kind,e.verification,e.provenance_ref
        FROM events e LEFT JOIN outbox o ON e.sequence=o.source_sequence AND o.destination='memory'
        LEFT JOIN suppressions s ON s.source_sequence=e.sequence
        WHERE e.sequence=:origin AND e.portable_source_id IS NULL AND ",
            exact_scope!(),
            "
          AND (e.memory_eligible=1 OR s.source_sequence IS NOT NULL)"
        ))
        .map_err(db_error)?;
    for source in &package.sources {
        let row = statement
            .query_row(
                scope_parameters!(scope, ":origin": signed(source.origin_sequence)?),
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, bool>(3)?,
                        scope.map(|_| SourceMetadata::read(r, 4)).transpose()?,
                    ))
                },
            )
            .optional()
            .map_err(db_error)?;
        let Some((id, text, revision, suppressed, metadata)) = row else {
            return Err(CommitError::IdempotencyConflict);
        };
        if id != source.source_id
            || unsigned(revision)? != source.source_revision
            || metadata != source.metadata
        {
            return Err(CommitError::IdempotencyConflict);
        }
        if suppressed {
            tombstones.insert(id);
        } else if text.as_deref() != Some(source.text.as_str()) {
            return Err(CommitError::IdempotencyConflict);
        }
    }
    Ok(tombstones)
}

fn import_source(
    conn: &Connection,
    package: &ExportPackage,
    source: &UserExperience,
    admit: impl FnOnce() -> Result<(), CommitError>,
) -> Result<bool, CommitError> {
    let scope = package.binding.conversation.as_ref();
    let existing = conn.query_row(concat!("SELECT e.approved_text,
        coalesce(e.portable_source_revision,NULLIF(o.source_revision,0),e.sequence),
        coalesce(e.portable_origin_lineage,a.lineage),coalesce(e.portable_origin_sequence,e.sequence),
        (", exact_scope!(), ") IS TRUE,
        e.occurred_at,e.observed_at,e.ingested_at_ms,e.source_kind,e.verification,e.provenance_ref
        FROM events e LEFT JOIN outbox o ON e.sequence=o.source_sequence AND o.destination='memory'
        CROSS JOIN memory_export_authority a
        WHERE e.portable_source_id=:id OR (e.portable_source_id IS NULL AND e.event_id=:id
            AND (e.memory_eligible=1 OR e.retention_class='index_eligible'))
        ORDER BY e.portable_source_id IS NOT NULL DESC LIMIT 1"),
        scope_parameters!(scope, ":id": source.source_id), |row| Ok((
            row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?, row.get::<_, bool>(4)?,
            scope.map(|_| SourceMetadata::read(row, 5)).transpose()?,
        )),
    ).optional().map_err(db_error)?;
    if let Some((text, revision, lineage, origin_sequence, same_scope, metadata)) = existing {
        if same_scope
            && lineage == package.lineage
            && text.as_deref() == Some(source.text.as_str())
            && unsigned(revision)? == source.source_revision
            && unsigned(origin_sequence)? == source.origin_sequence
            && metadata == source.metadata
        {
            return Ok(false);
        }
        return Err(CommitError::IdempotencyConflict);
    }
    admit()?;
    let sequence = append_event(conn, &package.entity, "experience.imported", None)?;
    if let Some(scope) = scope {
        scope_event(conn, sequence, scope)?;
    }
    conn.execute("UPDATE events SET approved_text=?1,content_history=1,memory_eligible=1,retention_class='index_eligible',
        portable_source_id=?2,portable_source_revision=?3,portable_origin_sequence=?4,portable_origin_lineage=?5,provenance_ref=?2 WHERE sequence=?6",
        params![source.text,source.source_id,signed(source.source_revision)?,signed(source.origin_sequence)?,package.lineage,signed(sequence)?],
    ).map_err(db_error)?;
    if let Some(metadata) = &source.metadata {
        let time = metadata.time;
        conn.execute(
            "UPDATE events SET occurred_at=?1,observed_at=?2,ingested_at_ms=?3,
            source_kind=?4,verification=?5,provenance_ref=?6 WHERE sequence=?7",
            params![
                time.occurred_at_ms.map(signed).transpose()?,
                time.observed_at_ms.map(signed).transpose()?,
                time.recorded_at_ms.map(signed).transpose()?,
                metadata.source_kind,
                metadata.verification,
                metadata.origin_ref,
                signed(sequence)?
            ],
        )
        .map_err(db_error)?;
    }
    conn.execute("INSERT INTO outbox(source_sequence,destination,source_revision,bank_revision,idempotency_key) VALUES(?1,'memory',?2,?3,?4)",
        params![signed(sequence)?,signed(source.source_revision)?,signed(package.binding.revision)?,format!("memory:{sequence}")],
    ).map_err(db_error)?;
    Ok(true)
}

fn suppress_imported_copy(
    conn: &Connection,
    package: &ExportPackage,
    source: &UserExperience,
) -> Result<(), CommitError> {
    let scope = package.binding.conversation.as_ref();
    let sequence: Option<i64> = conn.query_row(concat!("SELECT e.sequence FROM events e
        CROSS JOIN memory_export_authority a
        LEFT JOIN outbox o ON e.sequence=o.source_sequence AND o.destination='memory'
        WHERE coalesce(e.portable_source_id,e.event_id)=:id
          AND coalesce(e.portable_origin_lineage,a.lineage)=:lineage
          AND coalesce(e.portable_origin_sequence,e.sequence)=:origin
          AND coalesce(e.portable_source_revision,NULLIF(o.source_revision,0),e.sequence)=:revision
          AND e.approved_text IS NOT NULL AND ", exact_scope!()),
        scope_parameters!(scope, ":id": source.source_id, ":lineage": package.lineage,
            ":origin": signed(source.origin_sequence)?, ":revision": signed(source.source_revision)?),
        |r| r.get(0),
    ).optional().map_err(db_error)?;
    if let Some(sequence) = sequence {
        crate::storage::memory::retention::suppress_in_transaction(
            conn,
            &package.entity,
            sequence,
        )?;
    }
    Ok(())
}

fn import_belief(
    conn: &Connection,
    package: &ExportPackage,
    belief: &PortableBelief,
    admit: impl FnOnce() -> Result<(), CommitError>,
) -> Result<bool, CommitError> {
    let binding = &package.binding;
    let evidence =
        serde_json::to_string(&belief.evidence).map_err(|_| CommitError::InvalidInput)?;
    let existing: Option<(i64,String,i64,String,String)> = conn.query_row("SELECT revision,bank,bank_revision,claim,evidence_json FROM adopted_beliefs WHERE belief_id=?1",
        [&belief.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).optional().map_err(db_error)?;
    let row = (
        signed(belief.revision)?,
        binding.bank.clone(),
        signed(binding.revision)?,
        belief.claim.clone(),
        evidence,
    );
    if let Some(existing) = existing {
        if existing == row {
            read_belief(conn, binding, &belief.id)?.ok_or(CommitError::Unavailable)?;
            return Ok(false);
        }
        return Err(CommitError::IdempotencyConflict);
    }
    admit()?;
    let sequence = append_belief_event(conn, &package.entity, binding, "belief.imported")?;
    conn.execute(
        "UPDATE events SET content_history=1,provenance_ref=?1,portable_origin_lineage=?2 WHERE sequence=?3",
        params![belief.id, package.lineage, signed(sequence)?],
    )
    .map_err(db_error)?;
    conn.execute(
        "INSERT INTO adopted_beliefs VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            belief.id,
            row.0,
            row.1,
            row.2,
            row.3,
            row.4,
            signed(sequence)?
        ],
    )
    .map_err(db_error)?;
    conn.execute("INSERT INTO belief_revisions VALUES (?1,?2,?3,?4,'adopted',?5,?6,'[]',
        '{\"reason\":\"legacy\",\"reviewed_at_ms\":null,\"valid_from_ms\":null,\"valid_to_ms\":null,\"confidence\":\"unknown\",\"confidence_method\":null}')",
        params![belief.id,row.0,signed(sequence)?,row.2,row.3,row.4]).map_err(db_error)?;
    Ok(true)
}

fn import_revision(
    conn: &Connection,
    package: &ExportPackage,
    id: &str,
    row: &PortableRevision,
    admit: impl FnOnce(u64) -> Result<(), CommitError>,
) -> Result<bool, CommitError> {
    let binding = &package.binding;
    let current = conn
        .query_row(
            "SELECT b.revision,b.bank,b.bank_revision,e.kind,e.portable_origin_lineage
         FROM adopted_beliefs b JOIN events e ON e.sequence=b.event_sequence WHERE b.belief_id=?1",
            [id],
            |r| {
                Ok((
                    crate::storage::sqlite::nonnegative(r, 0)?,
                    r.get::<_, String>(1)?,
                    crate::storage::sqlite::nonnegative(r, 2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                ))
            },
        )
        .optional()
        .map_err(db_error)?;
    if let Some((tip, bank, bank_revision, kind, lineage)) = &current {
        ensure_current_projection(conn, id)?;
        if bank != &binding.bank
            || *bank_revision != binding.revision
            || kind != "belief.imported"
            || lineage.as_deref() != Some(package.lineage.as_str())
        {
            return Err(CommitError::IdempotencyConflict);
        }
        if row.revision <= *tip {
            let existing = read_revision(conn, bank, id, row.revision)?
                .ok_or(CommitError::IdempotencyConflict)?;
            let scope = binding.conversation.as_ref();
            let same_origin: bool = conn.query_row(
                concat!("SELECT EXISTS(SELECT 1 FROM events e WHERE e.sequence=:sequence AND e.kind='belief.imported'
                 AND e.portable_origin_lineage=:lineage AND e.portable_origin_sequence=:origin
                 AND e.provenance_ref=:id AND ", exact_scope!(), ")"),
                scope_parameters!(scope, ":sequence": signed(existing.event_sequence)?, ":lineage": package.lineage,
                    ":origin": signed(row.origin_sequence)?, ":id": id),
                |r| r.get(0),
            ).map_err(db_error)?;
            if !same_origin
                || existing.bank_revision != binding.revision
                || PortableRevision::from_canonical(existing, row.origin_sequence) != *row
            {
                return Err(CommitError::IdempotencyConflict);
            }
            return Ok(false);
        }
    }
    if row.proposition.is_some() && !dependencies_current(conn, binding, row.dependencies())? {
        return Err(CommitError::IdempotencyConflict);
    }
    admit(2 + u64::from(current.is_none()))?;
    let sequence = append_belief_event(conn, &package.entity, binding, "belief.imported")?;
    conn.execute(
        "UPDATE events SET content_history=1,provenance_ref=?1,portable_origin_lineage=?2,
         portable_origin_sequence=?3,evidence_refs_json=?4 WHERE sequence=?5",
        params![
            id,
            package.lineage,
            signed(row.origin_sequence)?,
            serde_json::to_string(
                &row.dependencies()
                    .map(|item| &item.source_id)
                    .collect::<Vec<_>>()
            )
            .map_err(|_| CommitError::InvalidInput)?,
            signed(sequence)?
        ],
    )
    .map_err(db_error)?;
    let evidence = serde_json::to_string(&row.supporting).map_err(|_| CommitError::InvalidInput)?;
    conn.execute(
        "INSERT INTO adopted_beliefs VALUES(?1,?2,?3,?4,?5,?6,?7)
        ON CONFLICT(belief_id) DO UPDATE SET revision=excluded.revision,claim=excluded.claim,
        evidence_json=excluded.evidence_json,event_sequence=excluded.event_sequence",
        params![
            id,
            signed(row.revision)?,
            binding.bank,
            signed(binding.revision)?,
            row.active_claim(),
            evidence,
            signed(sequence)?
        ],
    )
    .map_err(db_error)?;
    let status = match row.status {
        BeliefStatus::Adopted => "adopted",
        BeliefStatus::Contested => "contested",
        BeliefStatus::Retracted => "retracted",
    };
    conn.execute(
        "INSERT INTO belief_revisions VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![
            id,
            signed(row.revision)?,
            signed(sequence)?,
            signed(binding.revision)?,
            status,
            row.proposition,
            evidence,
            serde_json::to_string(&row.contradicting).map_err(|_| CommitError::InvalidInput)?,
            serde_json::to_string(&row.review).map_err(|_| CommitError::InvalidInput)?
        ],
    )
    .map_err(db_error)?;
    Ok(true)
}

fn has_imported_history(conn: &Connection) -> Result<bool, CommitError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE portable_source_id IS NOT NULL OR portable_origin_lineage IS NOT NULL)
         OR EXISTS(SELECT 1 FROM belief_revisions r JOIN events e ON e.sequence=r.event_sequence
                   WHERE e.kind='belief.imported')",
        [], |row| row.get(0),
    ).map_err(db_error)
}

fn ledger_head(conn: &Connection) -> Result<(String, u64), CommitError> {
    let (lineage,sequence) = conn.query_row("SELECT a.lineage,h.sequence FROM memory_export_authority a CROSS JOIN canonical_head h WHERE a.singleton=1 AND h.singleton=1",
        [],|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?)),
    ).map_err(db_error)?;
    if !valid_lineage(&lineage) {
        return Err(CommitError::Unavailable);
    }
    Ok((lineage, unsigned(sequence)?))
}

fn valid_lineage(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}
fn number(value: &Value, key: &str) -> Result<u64, CommitError> {
    value[key].as_u64().ok_or(CommitError::InvalidInput)
}
fn unsigned(value: i64) -> Result<u64, CommitError> {
    u64::try_from(value).map_err(|_| CommitError::Unavailable)
}
