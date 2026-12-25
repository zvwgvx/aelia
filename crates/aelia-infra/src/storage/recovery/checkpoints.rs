use crate::storage::SqliteStore;
use aelia_domain::{CommitError, EntityId};
use rusqlite::{Connection, OpenFlags, backup::Backup};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

const MANIFEST: &str = "checkpoint.json";
const MIN_ARCHIVE_SCHEMA: i64 = 28;
const RETAINED_APPLICATION_ID: i64 = 0x4145_4c52;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointManifest {
    pub entity: EntityId,
    pub schema_version: u64,
    pub reducer_version: u64,
    pub sequence: u64,
    pub state_revision: u64,
    pub identity_revision: u64,
    pub sha256: String,
    pub kind: CheckpointKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointKind {
    ContentFree,
    RetainedLocal,
}

impl CheckpointKind {
    fn application_id(self) -> i64 {
        match self {
            Self::ContentFree => crate::storage::sqlite::APPLICATION_ID,
            Self::RetainedLocal => RETAINED_APPLICATION_ID,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestoreError {
    Store(CommitError),
    InvalidManifest,
    Integrity,
    JournalGap,
    LedgerRequired,
    UnsupportedHistory,
}

impl From<CommitError> for RestoreError {
    fn from(error: CommitError) -> Self {
        Self::Store(error)
    }
}

impl SqliteStore {
    pub fn create_checkpoint(
        &mut self,
        destination: &Path,
    ) -> Result<CheckpointManifest, RestoreError> {
        self.create_checkpoint_kind(destination, CheckpointKind::ContentFree)
            .map_err(|error| match error {
                RestoreError::UnsupportedHistory => CommitError::Unavailable.into(),
                other => other,
            })
    }

    pub fn create_retained_checkpoint(
        &mut self,
        destination: &Path,
    ) -> Result<CheckpointManifest, RestoreError> {
        self.create_checkpoint_kind(destination, CheckpointKind::RetainedLocal)
    }

    fn create_checkpoint_kind(
        &mut self,
        destination: &Path,
        kind: CheckpointKind,
    ) -> Result<CheckpointManifest, RestoreError> {
        let stage = self.stage_backup(destination, kind)?;
        let checksum = hash_file(&stage)?;
        let manifest = inspect_manifest(&stage, checksum, kind, kind.application_id())?;
        let mut json = serde_json::json!({ "entity": manifest.entity.as_str(), "schema_version":manifest.schema_version,
            "reducer_version":manifest.reducer_version,"sequence":manifest.sequence,"state_revision":manifest.state_revision,
            "identity_revision":manifest.identity_revision,"sha256":manifest.sha256 });
        if kind == CheckpointKind::RetainedLocal {
            json["kind"] = Value::from("retained-local");
        }
        let path = destination.join(MANIFEST);
        use std::io::Write as _;
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|_| CommitError::Unavailable)?;
        file.write_all(json.to_string().as_bytes())
            .and_then(|_| file.sync_all())
            .map_err(|_| CommitError::Unavailable)?;
        stage.install()?;
        Ok(manifest)
    }

    pub fn restore_to_directory(
        checkpoint: &Path,
        destination: &Path,
        expected_sequence: Option<u64>,
    ) -> Result<CheckpointManifest, RestoreError> {
        let (source, manifest) = verified_checkpoint(checkpoint)?;
        if manifest.kind == CheckpointKind::RetainedLocal {
            return Err(RestoreError::LedgerRequired);
        }
        if expected_sequence.is_some_and(|sequence| sequence != manifest.sequence) {
            return Err(RestoreError::JournalGap);
        }
        let stage = copy_to_staging(&source, destination, &manifest.sha256)?;
        if manifest.schema_version < crate::storage::sqlite::SCHEMA_VERSION as u64 {
            let mut target = open_database(&stage, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            target
                .execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL")
                .map_err(|_| RestoreError::Integrity)?;
            let tx = target
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|_| RestoreError::Integrity)?;
            upgrade_archive(&tx, &manifest)?;
            tx.commit().map_err(|_| RestoreError::Integrity)?;
        }
        stage.install()?;
        Ok(manifest)
    }
}

pub(in crate::storage) fn verified_checkpoint(
    checkpoint: &Path,
) -> Result<(PathBuf, CheckpointManifest), RestoreError> {
    crate::storage::private_dir::verify(checkpoint)?;
    let expected = read_manifest(&checkpoint.join(MANIFEST))?;
    for name in [
        "canonical.sqlite3-wal",
        "canonical.sqlite3-shm",
        "canonical.sqlite3-journal",
    ] {
        match fs::symlink_metadata(checkpoint.join(name)) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(RestoreError::Integrity),
        }
    }
    let source = checkpoint.join("canonical.sqlite3");
    let checksum = hash_file(&source)?;
    if checksum != expected.sha256 {
        return Err(RestoreError::Integrity);
    }
    let actual = inspect_manifest(
        &source,
        checksum,
        expected.kind,
        expected.kind.application_id(),
    )?;
    if actual != expected {
        return Err(RestoreError::Integrity);
    }
    Ok((source, actual))
}

pub(in crate::storage) fn upgrade_archive(
    conn: &Connection,
    manifest: &CheckpointManifest,
) -> Result<(), RestoreError> {
    let version =
        i64::try_from(manifest.schema_version).map_err(|_| RestoreError::InvalidManifest)?;
    crate::storage::sqlite::upgrade_recent_schema(conn, version)?;
    crate::storage::sqlite::verify_revision_alignment(conn)?;
    if conn
        .prepare("PRAGMA foreign_key_check")
        .and_then(|mut statement| statement.exists([]))
        .map_err(|_| RestoreError::Integrity)?
    {
        return Err(RestoreError::Integrity);
    }
    Ok(())
}

pub(in crate::storage) fn copy_to_staging(
    source: &Path,
    destination: &Path,
    checksum: &str,
) -> Result<StagedDatabase, RestoreError> {
    let stage = StagedDatabase::new(destination)?;
    {
        let mut input = fs::File::open(source).map_err(|_| RestoreError::Integrity)?;
        let mut output = stage.create_file()?;
        std::io::copy(&mut input, &mut output).map_err(|_| CommitError::Unavailable)?;
    }
    if hash_file(&stage)? != checksum {
        return Err(RestoreError::Integrity);
    }
    Ok(stage)
}

pub(in crate::storage) struct StagedDatabase {
    destination: PathBuf,
    path: PathBuf,
    installed: bool,
    _lock: fs::File,
}

impl StagedDatabase {
    fn new(destination: &Path) -> Result<Self, CommitError> {
        crate::storage::private_dir::ensure(destination, false)?;
        let lock = SqliteStore::lock_writer(&destination.join("canonical-writer.lock"))?;
        if fs::symlink_metadata(destination.join("canonical.sqlite3")).is_ok() {
            return Err(CommitError::WrongDatabase);
        }
        Ok(Self {
            destination: destination.to_owned(),
            path: destination.join("canonical.partial"),
            installed: false,
            _lock: lock,
        })
    }

    fn create_file(&self) -> Result<fs::File, CommitError> {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options
            .open(&self.path)
            .map_err(|_| CommitError::Unavailable)
    }

    pub(in crate::storage) fn install(mut self) -> Result<(), CommitError> {
        fs::File::open(&self.path)
            .and_then(|file| file.sync_all())
            .map_err(|_| CommitError::Unavailable)?;
        fs::hard_link(&self.path, self.destination.join("canonical.sqlite3"))
            .map_err(|_| CommitError::Unavailable)?;
        self.installed = true;
        fs::remove_file(&self.path).map_err(|_| CommitError::Unavailable)?;
        fs::File::open(&self.destination)
            .and_then(|file| file.sync_all())
            .map_err(|_| CommitError::Unavailable)?;
        Ok(())
    }
}

impl std::ops::Deref for StagedDatabase {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.path
    }
}

impl Drop for StagedDatabase {
    fn drop(&mut self) {
        if !self.installed {
            for name in [
                "canonical.partial",
                "canonical.partial-journal",
                MANIFEST,
                "canonical-writer.lock",
            ] {
                let _ = fs::remove_file(self.destination.join(name));
            }
            let _ = fs::remove_dir(&self.destination);
        }
    }
}

impl SqliteStore {
    /// Capture one SQLite-consistent image including committed WAL pages. This
    /// is a local recovery primitive, not the v0.4.0 export/deletion protocol.
    pub fn backup_to_new_directory(&mut self, destination: &Path) -> Result<(), CommitError> {
        self.stage_backup(destination, CheckpointKind::ContentFree)
            .and_then(|stage| stage.install().map_err(Into::into))
            .map_err(|error| match error {
                RestoreError::Store(error) => error,
                _ => CommitError::Unavailable,
            })
    }

    fn stage_backup(
        &mut self,
        destination: &Path,
        kind: CheckpointKind,
    ) -> Result<StagedDatabase, RestoreError> {
        if !self.conn.is_autocommit() {
            return Err(CommitError::Busy.into());
        }
        check_history(&self.conn, kind)?;
        let stage = StagedDatabase::new(destination)?;
        stage.create_file()?;
        let mut staged = open_database(&stage, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        Backup::new(&self.conn, &mut staged)
            .and_then(|backup| backup.run_to_completion(256, Duration::ZERO, None))
            .map_err(|_| CommitError::Unavailable)?;
        check_history(&staged, kind)?;
        let integrity: String = staged
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .map_err(|_| CommitError::Unavailable)?;
        if integrity != "ok" {
            return Err(RestoreError::Integrity);
        }
        let journal: String = staged
            .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
            .map_err(|_| RestoreError::Integrity)?;
        if journal != "delete" {
            return Err(RestoreError::Integrity);
        }
        if kind == CheckpointKind::RetainedLocal {
            staged
                .pragma_update(None, "application_id", RETAINED_APPLICATION_ID)
                .and_then(|()| staged.execute_batch("VACUUM"))
                .map_err(|_| RestoreError::Integrity)?;
        }
        Ok(stage)
    }
}

pub(in crate::storage) fn check_history(
    conn: &Connection,
    kind: CheckpointKind,
) -> Result<(), RestoreError> {
    let platform: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM participation WHERE message_json IS NOT NULL)
        OR EXISTS(SELECT 1 FROM events WHERE conversation_platform IS NOT NULL OR visibility<>'local')
        OR EXISTS(SELECT 1 FROM source_checkpoints) OR EXISTS(SELECT 1 FROM source_terminals)
        OR EXISTS(SELECT 1 FROM reply_revocations) OR EXISTS(SELECT 1 FROM reply_grants)
        OR EXISTS(SELECT 1 FROM platform_deliveries)", [], |r| r.get(0)).map_err(|_| RestoreError::Integrity)?;
    let unsupported: bool = match kind {
        CheckpointKind::ContentFree => conn.query_row("SELECT
            EXISTS(SELECT 1 FROM events WHERE content_history=1 OR approved_text IS NOT NULL)
            OR EXISTS(SELECT 1 FROM suppressions) OR EXISTS(SELECT 1 FROM memory_bindings)
            OR EXISTS(SELECT 1 FROM adopted_beliefs)", [], |r| r.get(0)),
        CheckpointKind::RetainedLocal => conn.query_row("SELECT
            EXISTS(SELECT 1 FROM memory_bindings WHERE scope_key<>'null')
            OR EXISTS(SELECT 1 FROM events WHERE portable_source_id IS NOT NULL)
            OR EXISTS(SELECT 1 FROM events e WHERE (e.content_history=1 OR e.approved_text IS NOT NULL)
                AND NOT ((e.kind='experience.recorded' AND e.payload_json IS NULL AND e.content_history=1
                    AND (e.approved_text IS NOT NULL OR EXISTS(SELECT 1 FROM suppressions s WHERE s.source_sequence=e.sequence)))
                OR (e.kind IN ('belief.adopted','belief.contested','belief.retracted') AND e.content_history=1 AND e.approved_text IS NULL AND e.payload_json IS NULL)))
            OR EXISTS(SELECT 1 FROM outbox WHERE destination NOT IN ('projection','memory','memory_delete','local_presentation'))", [], |r| r.get(0)),
    }.map_err(|_| RestoreError::Integrity)?;
    if platform || unsupported {
        return Err(RestoreError::UnsupportedHistory);
    }
    Ok(())
}

pub(in crate::storage) fn hash_file(path: &Path) -> Result<String, RestoreError> {
    let meta = fs::symlink_metadata(path).map_err(|_| RestoreError::Integrity)?;
    if !meta.is_file() {
        return Err(RestoreError::Integrity);
    }
    let mut file = fs::File::open(path).map_err(|_| RestoreError::Integrity)?;
    let mut digest = Sha256::new();
    let mut buffer = [0; 65536];
    loop {
        let size = file
            .read(&mut buffer)
            .map_err(|_| RestoreError::Integrity)?;
        if size == 0 {
            break;
        }
        digest.update(&buffer[..size]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn read_manifest(path: &Path) -> Result<CheckpointManifest, RestoreError> {
    let meta = fs::symlink_metadata(path).map_err(|_| RestoreError::InvalidManifest)?;
    if !meta.is_file() || meta.len() > 4_096 {
        return Err(RestoreError::InvalidManifest);
    }
    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(4_097).read_to_end(&mut bytes))
        .map_err(|_| RestoreError::InvalidManifest)?;
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| RestoreError::InvalidManifest)?;
    let number = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_u64)
            .ok_or(RestoreError::InvalidManifest)
    };
    let entity = value
        .get("entity")
        .and_then(Value::as_str)
        .filter(|id| aelia_domain::valid_perception_id(id))
        .ok_or(RestoreError::InvalidManifest)?;
    let sha256 = value
        .get("sha256")
        .and_then(Value::as_str)
        .filter(|value| value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or(RestoreError::InvalidManifest)?;
    let manifest = CheckpointManifest {
        entity: EntityId::new(entity),
        schema_version: number("schema_version")?,
        reducer_version: number("reducer_version")?,
        sequence: number("sequence")?,
        state_revision: number("state_revision")?,
        identity_revision: number("identity_revision")?,
        sha256: sha256.into(),
        kind: match value.get("kind") {
            None => CheckpointKind::ContentFree,
            Some(kind) if kind == "retained-local" => CheckpointKind::RetainedLocal,
            _ => return Err(RestoreError::InvalidManifest),
        },
    };
    if !(MIN_ARCHIVE_SCHEMA as u64..=crate::storage::sqlite::SCHEMA_VERSION as u64)
        .contains(&manifest.schema_version)
        || manifest.reducer_version != 1
    {
        return Err(RestoreError::InvalidManifest);
    }
    Ok(manifest)
}

pub(in crate::storage) fn open_database(
    path: &Path,
    flags: OpenFlags,
) -> Result<Connection, RestoreError> {
    let parent = path.parent().ok_or(RestoreError::Integrity)?;
    let name = path.file_name().ok_or(RestoreError::Integrity)?;
    let absolute = fs::canonicalize(parent)
        .map_err(|_| RestoreError::Integrity)?
        .join(name);
    Connection::open_with_flags(absolute, flags | OpenFlags::SQLITE_OPEN_NOFOLLOW)
        .map_err(|_| RestoreError::Integrity)
}

pub(in crate::storage) fn inspect_manifest(
    path: &Path,
    sha256: String,
    kind: CheckpointKind,
    expected_application: i64,
) -> Result<CheckpointManifest, RestoreError> {
    let conn = open_database(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let schema: i64 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(|_| RestoreError::Integrity)?;
    let application: i64 = conn
        .pragma_query_value(None, "application_id", |r| r.get(0))
        .map_err(|_| RestoreError::Integrity)?;
    if !(MIN_ARCHIVE_SCHEMA..=crate::storage::sqlite::SCHEMA_VERSION).contains(&schema)
        || application != expected_application
    {
        return Err(RestoreError::InvalidManifest);
    }
    let check: String = conn
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .map_err(|_| RestoreError::Integrity)?;
    if check != "ok"
        || conn
            .prepare("PRAGMA foreign_key_check")
            .and_then(|mut statement| statement.exists([]))
            .map_err(|_| RestoreError::Integrity)?
    {
        return Err(RestoreError::Integrity);
    }
    check_history(&conn, kind)?;
    if kind == CheckpointKind::RetainedLocal
        && schema >= crate::storage::sqlite::BELIEF_HISTORY_SCHEMA
    {
        crate::storage::recovery::restore::validate_beliefs(&conn)?;
    }
    let (id,sequence,state,identity,cognitive): (String,i64,i64,i64,i64) = conn.query_row(
        "SELECT h.entity_id,h.sequence,h.state_revision,h.identity_revision,c.revision FROM canonical_head h JOIN cognitive_state c ON c.singleton=h.singleton
        JOIN identity_revisions i ON i.revision=h.identity_revision WHERE h.singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).map_err(|_| RestoreError::Integrity)?;
    let (events, head, first): (i64, i64, i64) = conn
        .query_row(
            "SELECT count(*),coalesce(max(sequence),0),coalesce(min(sequence),1) FROM events",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|_| RestoreError::Integrity)?;
    if head != sequence || events != sequence || first != 1 {
        return Err(RestoreError::JournalGap);
    }
    if cognitive != state || !aelia_domain::valid_perception_id(&id) || identity <= 0 {
        return Err(RestoreError::Integrity);
    }
    let entity = EntityId::new(id);
    crate::storage::canonical::identity::read_projection(&conn, &entity)
        .map_err(|_| RestoreError::Integrity)?;
    let number = |value| u64::try_from(value).map_err(|_| RestoreError::Integrity);
    Ok(CheckpointManifest {
        entity,
        schema_version: number(schema)?,
        reducer_version: 1,
        sequence: number(sequence)?,
        state_revision: number(state)?,
        identity_revision: number(identity)?,
        sha256,
        kind,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::BeliefChange;
    use aelia_domain::{
        BeliefConfidence, BeliefReason, BeliefUpdate, CanonicalCommand, MemoryBinding, Provenance,
        Retention,
    };

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir()
                .join(format!("aelia-checkpoint-{}-{stamp}", std::process::id()));
            crate::storage::private_dir::ensure(&path, false).unwrap();
            Self(path)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn archive_at_schema(checkpoint: &Path, version: u64) -> String {
        let image = checkpoint.join("canonical.sqlite3");
        let conn = open_database(&image, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
        conn.execute_batch("DROP INDEX participation_message_changes;")
            .unwrap();
        if version < 32 {
            conn.execute_batch(
                "DROP TABLE social_interactions;
                 ALTER TABLE participation DROP COLUMN local_scope_json;",
            )
            .unwrap();
        }
        if version < 31 {
            conn.execute_batch("DROP TABLE local_presentations;")
                .unwrap();
        }
        if version < 30 {
            conn.execute_batch(
                "DROP TRIGGER memory_retain_enqueued;
                ALTER TABLE outbox DROP COLUMN enqueued_at_ms;
                ALTER TABLE outbox DROP COLUMN observed_indexed_at_ms;",
            )
            .unwrap();
        }
        if version == 28 {
            conn.execute_batch("DROP TABLE belief_revisions;").unwrap();
        }
        conn.pragma_update(None, "user_version", version as i64)
            .unwrap();
        drop(conn);
        let hash = hash_file(&image).unwrap();
        let manifest = checkpoint.join(MANIFEST);
        let mut json: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
        json["schema_version"] = Value::from(version);
        json["sha256"] = Value::from(hash.as_str());
        fs::write(manifest, json.to_string()).unwrap();
        hash
    }

    #[test]
    fn content_free_schema_29_archive_restores_and_replays_without_modifying_source() {
        let fixture = Fixture::new();
        let entity = EntityId::new("legacy-content-free");
        let mut store = SqliteStore::open(&fixture.0.join("authority"), &entity).unwrap();
        let set = |key: &str, expected_revision, value| CanonicalCommand::SetState {
            key: key.into(),
            expected_revision,
            value,
        };
        store.commit(&set("before", 0, 8)).unwrap();
        let checkpoint = fixture.0.join("checkpoint");
        store.create_checkpoint(&checkpoint).unwrap();
        let original_checksum = archive_at_schema(&checkpoint, 29);
        store.commit(&set("after", 1, 16)).unwrap();
        let destination = fixture.0.join("restored");
        let manifest =
            SqliteStore::restore_to_directory(&checkpoint, &destination, Some(1)).unwrap();
        assert_eq!(manifest.schema_version, 29);
        let raw = open_database(
            &destination.join("canonical.sqlite3"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(
            raw.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            crate::storage::sqlite::SCHEMA_VERSION
        );
        let replayed = fixture.0.join("replayed");
        assert_eq!(
            store
                .replay_scalar_checkpoint(&checkpoint, &replayed, 2)
                .unwrap(),
            2
        );
        let copy = SqliteStore::open(&replayed, &entity).unwrap();
        assert_eq!(copy.head().unwrap(), store.head().unwrap());
        assert_eq!(
            hash_file(&checkpoint.join("canonical.sqlite3")).unwrap(),
            original_checksum
        );
        assert_eq!(
            read_manifest(&checkpoint.join(MANIFEST))
                .unwrap()
                .schema_version,
            29
        );
    }

    #[test]
    fn retained_schema_28_archive_upgrades_with_current_ledger_before_exposure() {
        let fixture = Fixture::new();
        let entity = EntityId::new("legacy-retained");
        let mut authority = SqliteStore::open(&fixture.0.join("authority"), &entity).unwrap();
        let binding = MemoryBinding {
            bank: "reports".into(),
            conversation: None,
            revision: 1,
        };
        authority.bind_memory(&binding).unwrap();
        for key in ["removed", "independent"] {
            authority
                .commit(&CanonicalCommand::Experience {
                    key: key.into(),
                    source: "fixture".into(),
                    text: key.into(),
                    retention: Retention::IndexEligible,
                })
                .unwrap();
        }
        let support = Provenance {
            source_id: "legacy-retained:2".into(),
            source_revision: 2,
            deletion_generation: 0,
            scope: binding.bank.clone(),
        };
        authority
            .revise_belief(BeliefChange {
                binding: &binding,
                id: "seal",
                attempt: None,
                now_ms: 100,
                expected_revision: 0,
                expected_state: 0,
                expected_identity: 1,
                max_bytes: 1_024,
                update: BeliefUpdate::Adopt {
                    proposition: "independently supported".into(),
                    supporting: vec![support],
                    validity: Default::default(),
                },
            })
            .unwrap();
        let checkpoint = fixture.0.join("checkpoint");
        let captured = authority.create_retained_checkpoint(&checkpoint).unwrap();
        let original_checksum = archive_at_schema(&checkpoint, 28);
        authority.suppress_source(1).unwrap();
        let destination = fixture.0.join("restored");
        assert_eq!(
            SqliteStore::restore_to_directory(&checkpoint, &destination, None),
            Err(RestoreError::LedgerRequired)
        );
        assert!(!destination.exists());
        let report = authority
            .restore_retained_checkpoint(&checkpoint, &destination)
            .unwrap();
        assert_eq!(report.sequence, captured.sequence + 2);
        assert_eq!(report.state_revision, captured.state_revision);
        let restored = SqliteStore::open(&destination, &entity).unwrap();
        assert!(restored.controller_paused().unwrap());
        assert!(restored.validate_provider_binding(&binding).is_err());
        assert_eq!(restored.read_retained(1).unwrap(), None);
        assert_eq!(restored.suppression_generation(1).unwrap(), 1);
        let row = restored
            .belief_revision(&binding, "seal", 1)
            .unwrap()
            .unwrap();
        assert_eq!(row.proposition.as_deref(), Some("independently supported"));
        assert_eq!(row.reason, BeliefReason::Legacy);
        assert_eq!(row.confidence, BeliefConfidence::Unknown);
        assert_eq!(row.reviewed_at_ms, None);
        assert_eq!(
            hash_file(&checkpoint.join("canonical.sqlite3")).unwrap(),
            original_checksum
        );
        assert_eq!(
            read_manifest(&checkpoint.join(MANIFEST))
                .unwrap()
                .schema_version,
            28
        );
    }
}
