use crate::storage::{
    SqliteStore,
    perception::ingress::db_error,
    sqlite::{BUSY_TIMEOUT, nonnegative, verify_revision_alignment},
};
use aelia_core::{observability::StorageMetrics, state::kernel::StateStore};
use aelia_domain::{CommitError, StorageConfig};
use rusqlite::Connection;
use std::{cell::Cell, time::Duration};

const RECEIPT_HEADROOM_BYTES: u64 = 512 * 1024;
const WAL_COMMIT_HEADROOM_BYTES: u64 = 64 * 1024;
pub(super) const WRITE_HEADROOM_BYTES: u64 = 128 * 1024;
const WAL_FRAME_OVERHEAD: u64 = 24;
const WAL_TAIL_FRAMES: u64 = 2;
const MAX_AUTO_CHECKPOINT_FRAMES: u64 = 1000;
const MAX_FAST_PATH_BYTES: u64 = WRITE_HEADROOM_BYTES * 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Pressure {
    Open,
    Throttled,
    Unavailable,
}

pub(super) struct StoragePressure {
    limits: StorageConfig,
    state: Cell<Pressure>,
}

impl StoragePressure {
    pub(super) fn new(limits: StorageConfig) -> Result<Self, CommitError> {
        limits.validate().map_err(|_| CommitError::InvalidInput)?;
        Ok(Self {
            limits,
            state: Cell::new(Pressure::Throttled),
        })
    }

    fn permits_estimated_growth(&self, metrics: StorageMetrics, estimate: u64) -> bool {
        metrics.bytes.saturating_add(estimate) < self.limits.bytes_high
            && metrics.free_bytes.is_none_or(|free| {
                free > self
                    .limits
                    .free_bytes_min
                    .saturating_add(RECEIPT_HEADROOM_BYTES)
                    .saturating_add(estimate)
            })
    }

    fn check(
        &self,
        metrics: StorageMetrics,
        records: u64,
        write_bytes: u64,
        health: impl FnOnce() -> Result<(), CommitError>,
    ) -> Result<(), CommitError> {
        if self.state.get() != Pressure::Open {
            if metrics.records >= self.limits.records_low
                || metrics.bytes >= self.limits.bytes_low
                || metrics.free_bytes.is_some_and(|free| {
                    free <= self.limits.free_bytes_resume.max(
                        self.limits
                            .free_bytes_min
                            .saturating_add(RECEIPT_HEADROOM_BYTES)
                            .saturating_add(write_bytes),
                    )
                })
            {
                return Err(CommitError::Busy);
            }
            if let Err(error) = health() {
                self.state.set(Pressure::Unavailable);
                return Err(error);
            }
            self.state.set(Pressure::Open);
        }
        if metrics.records.saturating_add(records) >= self.limits.records_high
            || metrics.bytes >= self.limits.bytes_high
            || metrics.free_bytes.is_some_and(|free| {
                free <= self
                    .limits
                    .free_bytes_min
                    .saturating_add(RECEIPT_HEADROOM_BYTES)
                    .saturating_add(write_bytes)
            })
        {
            self.state.set(Pressure::Throttled);
            return Err(CommitError::Busy);
        }
        Ok(())
    }
}

impl SqliteStore {
    pub(super) fn start_storage_accounting(&self) -> Result<(), CommitError> {
        let pressure = self.pressure.as_ref().ok_or(CommitError::Unavailable)?;
        self.conn
            .execute_batch(include_str!("pressure.sql"))
            .map_err(db_error)?;
        let frame_bytes = page_size(&self.conn)?.saturating_add(WAL_FRAME_OVERHEAD);
        let frames =
            (pressure.limits.bytes_low / 8 / frame_bytes).clamp(1, MAX_AUTO_CHECKPOINT_FRAMES);
        self.conn
            .pragma_update(None, "wal_autocheckpoint", frames as i64)
            .map_err(db_error)
    }

    pub fn storage_health(&self) -> Result<(), CommitError> {
        verify_revision_alignment(&self.conn)?;
        self.current_state().map_err(|_| CommitError::Unavailable)?;
        self.identity_projection()
            .map_err(|_| CommitError::Unavailable)?;
        if self.conn.is_readonly("main").map_err(db_error)? {
            return Err(CommitError::Unavailable);
        }
        Ok(())
    }

    pub fn storage_metrics(&self) -> Result<Option<StorageMetrics>, CommitError> {
        if self.pressure.is_none() {
            return Ok(None);
        }
        self.measure_storage().map(Some)
    }

    pub fn check_storage_admission(&self) -> Result<(), CommitError> {
        self.admit_storage(0, WRITE_HEADROOM_BYTES)
    }

    pub fn maintain_storage(&self) -> Result<(), CommitError> {
        let Some(pressure) = &self.pressure else {
            return Ok(());
        };
        if pressure.state.get() != Pressure::Open && self.conn.is_autocommit() {
            let metrics = self.measure_storage()?;
            if metrics.records < pressure.limits.records_low
                && (metrics.bytes >= pressure.limits.bytes_low
                    || metrics
                        .free_bytes
                        .is_some_and(|free| free <= pressure.limits.free_bytes_resume))
            {
                let reclaimable = std::fs::symlink_metadata(
                    self.state_dir
                        .as_ref()
                        .ok_or(CommitError::Unavailable)?
                        .join("canonical.sqlite3-wal"),
                )
                .is_ok_and(|meta| meta.is_file() && meta.len() > 32);
                if reclaimable
                    && metrics
                        .free_bytes
                        .is_some_and(|free| free > WAL_COMMIT_HEADROOM_BYTES)
                {
                    self.truncate_wal_if_idle()?;
                }
            }
        }
        self.check_storage_admission()
    }

    fn truncate_wal_if_idle(&self) -> Result<(), CommitError> {
        self.conn.busy_timeout(Duration::ZERO).map_err(db_error)?;
        let result = self.conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
        self.conn.busy_timeout(BUSY_TIMEOUT).map_err(db_error)?;
        match result.map_err(db_error) {
            Ok(()) | Err(CommitError::Busy) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(super) fn admit_storage(&self, records: u64, bytes: u64) -> Result<(), CommitError> {
        let Some(pressure) = &self.pressure else {
            return Ok(());
        };
        pressure.check(self.measure_storage()?, records, bytes, || {
            self.storage_health()
        })
    }

    pub(super) fn reserve_available(&self) -> Result<(), CommitError> {
        if self.pressure.is_some()
            && self
                .free_storage_bytes()?
                .is_some_and(|bytes| bytes <= WAL_COMMIT_HEADROOM_BYTES)
        {
            return Err(CommitError::Unavailable);
        }
        Ok(())
    }

    pub(super) fn check_storage_commit(&self, estimated_growth: u64) -> Result<(), CommitError> {
        let Some(pressure) = &self.pressure else {
            return Ok(());
        };
        let metrics = self.measure_storage()?;
        if estimated_growth <= MAX_FAST_PATH_BYTES
            && pressure.permits_estimated_growth(metrics, MAX_FAST_PATH_BYTES)
        {
            return pressure.check(metrics, 0, MAX_FAST_PATH_BYTES, || self.storage_health());
        }
        self.flush_storage_pages()?;
        let mut metrics = self.measure_storage()?;
        metrics.bytes = metrics.bytes.saturating_add(
            page_size(&self.conn)?
                .saturating_add(WAL_FRAME_OVERHEAD)
                .saturating_mul(WAL_TAIL_FRAMES),
        );
        pressure.check(metrics, 0, WAL_COMMIT_HEADROOM_BYTES, || {
            self.storage_health()
        })
    }

    pub(super) fn check_reconciliation_claim(&self) -> Result<(), CommitError> {
        self.flush_storage_pages()?;
        self.reserve_available()
    }

    fn flush_storage_pages(&self) -> Result<(), CommitError> {
        let Some(pressure) = &self.pressure else {
            return Ok(());
        };
        self.conn.cache_flush().map_err(|error| {
            let error = db_error(error);
            if error == CommitError::Unavailable {
                pressure.state.set(Pressure::Unavailable);
            }
            error
        })
    }

    fn measure_storage(&self) -> Result<StorageMetrics, CommitError> {
        let pressure = self.pressure.as_ref().ok_or(CommitError::Unavailable)?;
        let result = (|| {
            let records = self
                .conn
                .prepare_cached("SELECT total FROM temp.admission_records WHERE singleton = 1")
                .map_err(db_error)?
                .query_row([], |row| nonnegative(row, 0))
                .map_err(db_error)?;
            let (bytes, free_bytes) = if let Some(path) = &self.state_dir {
                let bytes = storage_file_bytes(path)?;
                (
                    bytes.max(page_bytes(&self.conn)?),
                    self.free_storage_bytes()?,
                )
            } else {
                (page_bytes(&self.conn)?, None)
            };
            Ok(StorageMetrics {
                records,
                bytes,
                free_bytes,
                throttled: pressure.state.get() != Pressure::Open,
            })
        })();
        if result.is_err() {
            pressure.state.set(Pressure::Unavailable);
        }
        result
    }

    fn free_storage_bytes(&self) -> Result<Option<u64>, CommitError> {
        if self.state_dir.is_none() {
            return Ok(None);
        }
        #[cfg(unix)]
        {
            let lock = self.writer_lock.as_ref().ok_or(CommitError::Unavailable)?;
            let stat = rustix::fs::fstatvfs(lock).map_err(|_| CommitError::Unavailable)?;
            if stat.f_flag.contains(rustix::fs::StatVfsMountFlags::RDONLY) || stat.f_frsize == 0 {
                return Err(CommitError::Unavailable);
            }
            stat.f_bavail
                .checked_mul(stat.f_frsize)
                .map(Some)
                .ok_or(CommitError::Unavailable)
        }
        #[cfg(not(unix))]
        Err(CommitError::Unavailable)
    }
}

fn page_bytes(conn: &Connection) -> Result<u64, CommitError> {
    let pages: u64 = conn
        .prepare_cached("PRAGMA main.page_count")
        .map_err(db_error)?
        .query_row([], |row| nonnegative(row, 0))
        .map_err(db_error)?;
    pages
        .checked_mul(page_size(conn)?)
        .ok_or(CommitError::Unavailable)
}

fn page_size(conn: &Connection) -> Result<u64, CommitError> {
    conn.prepare_cached("PRAGMA main.page_size")
        .map_err(db_error)?
        .query_row([], |row| nonnegative(row, 0))
        .map_err(db_error)
}

fn storage_file_bytes(dir: &std::path::Path) -> Result<u64, CommitError> {
    let mut bytes = 0u64;
    for (name, required) in [
        ("canonical.sqlite3", true),
        ("canonical.sqlite3-wal", false),
        ("canonical.sqlite3-shm", false),
    ] {
        match std::fs::symlink_metadata(dir.join(name)) {
            Ok(meta) if meta.is_file() => {
                bytes = bytes
                    .checked_add(meta.len())
                    .ok_or(CommitError::Unavailable)?;
            }
            Err(error) if !required && error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(CommitError::Unavailable),
        }
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn requires_all_low_watermarks_and_successful_health_before_reopening() {
        let limits = StorageConfig {
            records_high: 100,
            records_low: 50,
            bytes_high: 10_000,
            bytes_low: 5_000,
            free_bytes_min: 1 << 20,
            free_bytes_resume: 2 << 20,
        };
        let headroom = 3 << 20;
        let ready = StorageMetrics {
            records: 49,
            bytes: 4999,
            free_bytes: Some(headroom),
            throttled: false,
        };
        let high_free = limits.free_bytes_min + RECEIPT_HEADROOM_BYTES + WRITE_HEADROOM_BYTES;
        for high in [
            StorageMetrics {
                records: limits.records_high - 1,
                ..ready
            },
            StorageMetrics {
                bytes: limits.bytes_high,
                ..ready
            },
            StorageMetrics {
                free_bytes: Some(high_free),
                ..ready
            },
        ] {
            let pressure = StoragePressure::new(limits).unwrap();
            pressure
                .check(ready, 1, WRITE_HEADROOM_BYTES, || Ok(()))
                .unwrap();
            let no_health_check =
                || panic!("must not probe health before dropping below all watermarks");
            assert_eq!(
                pressure.check(high, 1, WRITE_HEADROOM_BYTES, no_health_check),
                Err(CommitError::Busy)
            );
            for still_throttled in [
                StorageMetrics {
                    records: limits.records_low,
                    ..ready
                },
                StorageMetrics {
                    bytes: limits.bytes_low,
                    ..ready
                },
                StorageMetrics {
                    free_bytes: Some(limits.free_bytes_resume),
                    ..ready
                },
            ] {
                assert_eq!(
                    pressure.check(still_throttled, 1, WRITE_HEADROOM_BYTES, no_health_check),
                    Err(CommitError::Busy)
                );
            }
            assert_eq!(
                pressure.check(ready, 1, WRITE_HEADROOM_BYTES, || Err(
                    CommitError::Unavailable
                )),
                Err(CommitError::Unavailable)
            );
            assert_eq!(pressure.state.get(), Pressure::Unavailable);
            let checked = Cell::new(false);
            pressure
                .check(ready, 1, WRITE_HEADROOM_BYTES, || {
                    checked.set(true);
                    Ok(())
                })
                .unwrap();
            assert!(checked.get());
            assert_eq!(pressure.state.get(), Pressure::Open);
        }
    }
}
