use super::SqliteStore;
use aelia_domain::CommitError;
use rusqlite::backup::Backup;
use std::{fs, path::Path, time::Duration};

impl SqliteStore {
    /// Capture one SQLite-consistent image including committed WAL pages. This
    /// is a local recovery primitive, not the v0.4.0 export/deletion protocol.
    pub fn backup_to_new_directory(&mut self, destination: &Path) -> Result<(), CommitError> {
        let has_retained_history: bool = self
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM events WHERE kind='experience.recorded')",
                [],
                |row| row.get(0),
            )
            .map_err(|_| CommitError::Unavailable)?;
        // Deleted payloads may remain in database pages. Do not export even a
        // logically suppressed history until ledger-aware restore exists.
        if has_retained_history {
            return Err(CommitError::Unavailable);
        }
        super::private_dir::ensure(destination, false)?;
        let staging_path = destination.join("checkpoint.partial");
        let mut staged =
            rusqlite::Connection::open(&staging_path).map_err(|_| CommitError::Unavailable)?;
        Backup::new(&self.conn, &mut staged)
            .and_then(|backup| backup.run_to_completion(256, Duration::ZERO, None))
            .map_err(|_| CommitError::Unavailable)?;
        let integrity: String = staged
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .map_err(|_| CommitError::Unavailable)?;
        if integrity != "ok" {
            return Err(CommitError::Unavailable);
        }
        drop(staged);
        fs::File::open(&staging_path)
            .and_then(|file| file.sync_all())
            .map_err(|_| CommitError::Unavailable)?;
        fs::rename(staging_path, destination.join("canonical.sqlite3"))
            .map_err(|_| CommitError::Unavailable)?;
        fs::File::open(destination)
            .and_then(|file| file.sync_all())
            .map_err(|_| CommitError::Unavailable)?;
        Ok(())
    }
}
