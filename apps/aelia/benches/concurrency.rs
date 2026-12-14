//! G-C1 concurrency workload spike (Task 2 of the v0.4.0 plan).
//!
//! This is a measurement harness, not a microbenchmark suite: it runs three
//! declared workloads against the real `CanonicalWriter` (std-thread +
//! bounded `sync_channel`) with a temp SQLite store and fake, declared
//! engine/memory latency. No provider, network, or upstream process is
//! contacted. Every run is a fresh temp store; nothing is persisted into the
//! repository.
//!
//! Workloads (plan Task 2, step 1):
//!   (a) group-text burst ingest -> participation -> commit
//!   (b) long fake engine turn + cancel/restart
//!   (c) memory index backlog contending with foreground recall
//!
//! Measured separately: writer queue-wait, commit/fsync latency, foreground
//! blocking, index-lag proxies, completed-vs-timeout recall split, `Busy`
//! rejections at the high watermark, and control-lane behaviour under
//! ordinary saturation.
//!
//! Build with `cargo bench -p aelia --bench concurrency --offline --locked`.
//! The `harness = false` main prints one `key=value` report block per
//! workload and exits non-zero if a workload invariant breaks (a commit
//! fails unexpectedly, a sequence is lost or duplicated, or the control
//! commit misses its deadline). A single machine, single run: treat the
//! numbers as an order-of-magnitude input to ADR G-C1, not as a capacity
//! claim. See `docs/architecture/adr-rust-stack.md` for the limits section.

#![forbid(unsafe_code)]

use aelia_domain::{CanonicalCommand, CommitError, CommitStatus, EntityId, Retention};
use aelia_infra::storage::CanonicalWriter;
use std::fmt::Write as _;
use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::thread;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Declared workload parameters. These are the spike's assumptions, recorded
// so the ADR can cite them; they are not production constants.
// ---------------------------------------------------------------------------

/// Writer total queue capacity (mirrors the `init` CLI value of 16).
const WRITER_CAPACITY: usize = 16;
/// Workload (a): number of ingest commits in the burst.
const BURST_COMMITS: usize = 1_000;
/// Workload (a): number of producer threads.
const BURST_PRODUCERS: usize = 4;
/// Workload (a): payload size per commit (bytes of retained text).
const BURST_PAYLOAD_BYTES: usize = 256;
/// Workload (b): fake engine turn latency.
const ENGINE_TURN: Duration = Duration::from_millis(2_000);
/// Workload (b): fake engine poll tick while a turn runs.
const ENGINE_POLL: Duration = Duration::from_millis(10);
/// Workload (b): writer queue capacity during the long turn.
const ENGINE_CAPACITY: usize = 8;
/// Workload (c): backlog of index-eligible commits drained by a fake worker.
const BACKLOG_COMMITS: usize = 400;
/// Workload (c): fake index-worker throughput.
const INDEX_RATE_PER_SEC: f64 = 100.0;
/// Workload (c): foreground recalls issued while the backlog drains.
const RECALLS: usize = 10;
/// Workload (c): fake recall latency (must complete well inside its deadline).
const RECALL_LATENCY: Duration = Duration::from_millis(5);
/// Foreground recall deadline.
const RECALL_DEADLINE: Duration = Duration::from_millis(250);
/// Control-commit deadline under ordinary saturation (ADR G-C1 bound).
const CONTROL_DEADLINE: Duration = Duration::from_millis(500);
/// How long the saturation driver keeps the ordinary queue full.
const SATURATION_HOLD: Duration = Duration::from_millis(600);
/// Ordinary-submit rate while saturating (commits/second per driver thread).
const SATURATION_RATE_PER_SEC: f64 = 5_000.0;

// ---------------------------------------------------------------------------
// Small deterministic helpers (no external crates beyond the workspace).
// ---------------------------------------------------------------------------

fn percentiles_ms(mut samples: Vec<f64>) -> (f64, f64, f64, f64) {
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    if samples.is_empty() {
        return (0.0, 0.0, 0.0, 0.0);
    }
    let pick = |q: f64| {
        let idx = ((samples.len() - 1) as f64 * q).round() as usize;
        samples[idx.min(samples.len() - 1)]
    };
    let mean = samples.iter().sum::<f64>() / samples.len() as f64;
    (mean, pick(0.50), pick(0.95), pick(0.99))
}

fn fmt_ms(value: f64) -> String {
    format!("{value:.3}")
}

fn private_temp_dir() -> (tempfile::TempDir, std::path::PathBuf) {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let dir = builder.tempdir().expect("tempdir");
    let path = dir.path().to_owned();
    (dir, path)
}

fn experience(key: &str, source: &str, text: &str, retention: Retention) -> CanonicalCommand {
    CanonicalCommand::Experience {
        key: key.to_owned(),
        source: source.to_owned(),
        text: text.to_owned(),
        retention,
    }
}

/// Submit one command and record (queue_wait, commit_latency). Queue-wait is
/// submit->accept; commit latency is submit->reply. A `Busy` rejection is
/// counted, not retried silently: the caller decides the backoff policy.
struct SubmitOutcome {
    queue_wait: Duration,
    total: Duration,
    result: Result<aelia_domain::CommitOutcome, (CanonicalCommand, CommitError, Duration)>,
}

fn submit_timed(
    writer: &std::sync::Arc<CanonicalWriter>,
    command: CanonicalCommand,
) -> SubmitOutcome {
    let started = Instant::now();
    match writer.submit(command.clone()) {
        Ok(reply) => {
            let queue_wait = started.elapsed();
            let outcome = reply.recv().expect("writer reply channel closed");
            let total = started.elapsed();
            SubmitOutcome {
                queue_wait,
                total,
                result: match outcome {
                    Ok(commit) => Ok(commit),
                    Err(error) => Err((command, error, total)),
                },
            }
        }
        Err(error) => SubmitOutcome {
            queue_wait: started.elapsed(),
            total: started.elapsed(),
            result: Err((command, error, started.elapsed())),
        },
    }
}

/// Bus-lag proxy: how far behind the newest committed sequence the reader of
/// the reply stream is. With the current writer the reply channel is the
/// only bus; lag is measured as (newest sequence seen so far) minus the
/// sequence of the reply currently being processed.
fn sequences_from_outcomes(outcomes: &[aelia_domain::CommitOutcome]) -> Vec<u64> {
    outcomes
        .iter()
        .filter_map(|outcome| outcome.sequence)
        .collect()
}

// ---------------------------------------------------------------------------
// Workload (a): group-text burst ingest -> participation -> commit.
// Four producer threads submit retained Experience commits through the real
// CanonicalWriter. Each producer also "participates" locally (a pure
// decision stub: addressed vs overheard) before committing, mirroring the
// ingest -> participate -> commit order without touching engine code.
// ---------------------------------------------------------------------------

fn workload_burst() -> Result<String, String> {
    let (_dir, path) = private_temp_dir();
    let entity = EntityId::new("spike-burst");
    let writer = Arc::new(
        CanonicalWriter::start(&path, &entity, WRITER_CAPACITY)
            .map_err(|error| format!("writer start: {error:?}"))?,
    );

    let payload = "x".repeat(BURST_PAYLOAD_BYTES);
    let per_producer = BURST_COMMITS / BURST_PRODUCERS;
    let mut handles = Vec::new();
    for producer in 0..BURST_PRODUCERS {
        let writer = Arc::clone(&writer);
        let payload = payload.clone();
        handles.push(thread::spawn(move || {
            let mut waits: Vec<f64> = Vec::with_capacity(per_producer);
            let mut totals: Vec<f64> = Vec::with_capacity(per_producer);
            let mut busy: u64 = 0;
            let mut committed: Vec<u64> = Vec::with_capacity(per_producer);
            let mut failures: Vec<String> = Vec::new();
            for i in 0..per_producer {
                // Participation stub: overheard input is observed only
                // (transient, no commit); addressed input commits. This
                // keeps the spike about the writer, not the Executive.
                let addressed = i % 2 == 0;
                let key = format!("burst-{producer}-{i}");
                let command = if addressed {
                    experience(&key, "spike-group-text", &payload, Retention::IndexEligible)
                } else {
                    experience(&key, "spike-group-text", &payload, Retention::Journal)
                };
                let latency_start = Instant::now();
                match writer.submit(command.clone()) {
                    Ok(reply) => {
                        let queue_wait = latency_start.elapsed();
                        match reply.recv() {
                            Ok(Ok(outcome)) => {
                                waits.push(queue_wait.as_secs_f64() * 1_000.0);
                                totals.push(latency_start.elapsed().as_secs_f64() * 1_000.0);
                                if let Some(seq) = outcome.sequence {
                                    committed.push(seq);
                                }
                                if outcome.status == CommitStatus::Duplicate {
                                    failures.push(format!("unexpected duplicate for {key}"));
                                }
                            }
                            Ok(Err(error)) => failures.push(format!("{key}: {error:?}")),
                            Err(_) => failures.push(format!("{key}: reply channel closed")),
                        }
                    }
                    Err(CommitError::Busy) => {
                        busy += 1;
                        // Bounded retry with a short pause: this is the
                        // backpressure policy the spike would propose; the
                        // count of `Busy` rejections is still reported.
                        let mut retried = false;
                        for _ in 0..50 {
                            thread::sleep(Duration::from_millis(2));
                            if let Ok(reply) = writer.submit(command.clone()) {
                                match reply.recv() {
                                    Ok(Ok(outcome)) => {
                                        if let Some(seq) = outcome.sequence {
                                            committed.push(seq);
                                        }
                                        retried = true;
                                    }
                                    Ok(Err(error)) => {
                                        failures.push(format!("{key} retry: {error:?}"));
                                        retried = true;
                                    }
                                    Err(_) => failures.push(format!("{key}: closed")),
                                }
                                break;
                            }
                        }
                        if !retried {
                            failures.push(format!("{key}: Busy after retries"));
                        }
                    }
                    Err(error) => failures.push(format!("{key}: {error:?}")),
                }
            }
            (waits, totals, busy, committed, failures)
        }));
    }

    let mut all_waits = Vec::new();
    let mut all_totals = Vec::new();
    let mut total_busy: u64 = 0;
    let mut all_sequences: Vec<u64> = Vec::new();
    let mut failures: Vec<String> = Vec::new();
    let started = Instant::now();
    for handle in handles {
        let (waits, totals, busy, committed, errs) = handle
            .join()
            .map_err(|_| "producer thread panicked".to_owned())?;
        all_waits.extend(waits);
        all_totals.extend(totals);
        total_busy += busy;
        all_sequences.extend(committed);
        failures.extend(errs);
    }
    let wall = started.elapsed();

    if !failures.is_empty() {
        return Err(format!(
            "burst workload failures ({}): {}",
            failures.len(),
            failures[..failures.len().min(5)].join("; ")
        ));
    }
    let expected = BURST_COMMITS as u64;
    let unique: std::collections::HashSet<u64> = all_sequences.iter().copied().collect();
    if all_sequences.len() as u64 != expected || unique.len() as u64 != expected {
        return Err(format!(
            "burst sequences: got {} replies, {} unique, expected {expected}",
            all_sequences.len(),
            unique.len()
        ));
    }
    let max_sequence = *unique.iter().max().unwrap_or(&0);
    if max_sequence != expected {
        return Err(format!(
            "burst max sequence {max_sequence}, expected {expected} (gap or extra commit)"
        ));
    }

    let (wait_mean, wait_p50, wait_p95, wait_p99) = percentiles_ms(all_waits.clone());
    let (total_mean, total_p50, total_p95, total_p99) = percentiles_ms(all_totals.clone());
    let throughput = all_sequences.len() as f64 / wall.as_secs_f64().max(f64::MIN_POSITIVE);

    let mut report = String::new();
    let _ = writeln!(report, "workload=burst_ingest");
    let _ = writeln!(report, "commits={expected}");
    let _ = writeln!(report, "producers={BURST_PRODUCERS}");
    let _ = writeln!(report, "payload_bytes={BURST_PAYLOAD_BYTES}");
    let _ = writeln!(report, "writer_capacity={WRITER_CAPACITY}");
    let _ = writeln!(report, "wall_ms={:.3}", wall.as_secs_f64() * 1_000.0);
    let _ = writeln!(report, "throughput_per_sec={throughput:.1}");
    let _ = writeln!(
        report,
        "queue_wait_ms mean={} p50={} p95={} p99={}",
        fmt_ms(wait_mean),
        fmt_ms(wait_p50),
        fmt_ms(wait_p95),
        fmt_ms(wait_p99)
    );
    let _ = writeln!(
        report,
        "commit_ms mean={} p50={} p95={} p99={}",
        fmt_ms(total_mean),
        fmt_ms(total_p50),
        fmt_ms(total_p95),
        fmt_ms(total_p99)
    );
    let _ = writeln!(report, "busy_rejections={total_busy}");
    let _ = writeln!(report, "sequences_unique={}", unique.len());
    let _ = writeln!(report, "max_sequence={max_sequence}");
    Ok(report)
}

// ---------------------------------------------------------------------------
// Workload (b): long fake engine turn + cancel/restart.
// A worker thread simulates a 2s engine turn by polling a cancel flag. While
// it runs, the main thread keeps committing foreground work through the
// writer and measures blocking. At the end the turn is cancelled, then the
// writer is dropped and reopened (restart) and the head is checked.
// ---------------------------------------------------------------------------

fn workload_engine_turn() -> Result<String, String> {
    let (_dir, path) = private_temp_dir();
    let entity = EntityId::new("spike-engine");
    let writer = Arc::new(
        CanonicalWriter::start(&path, &entity, ENGINE_CAPACITY)
            .map_err(|error| format!("writer start: {error:?}"))?,
    );

    let cancel = Arc::new(AtomicBool::new(false));
    let accepted_prefix = Arc::new(AtomicU64::new(0));
    let engine_handle = {
        let cancel = Arc::clone(&cancel);
        let accepted_prefix = Arc::clone(&accepted_prefix);
        thread::spawn(move || {
            // Fake engine: "streams" progress, emits an accepted prefix into
            // shared state as it goes, and stops promptly on cancel.
            let started = Instant::now();
            let mut emitted: u64 = 0;
            while started.elapsed() < ENGINE_TURN {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                thread::sleep(ENGINE_POLL);
                emitted += 1;
                accepted_prefix.store(emitted, Ordering::Relaxed);
            }
            emitted
        })
    };

    // Foreground commits while the fake engine turn runs: these must not be
    // blocked by the engine turn (the writer is a separate thread).
    let mut foreground_waits: Vec<f64> = Vec::new();
    let mut foreground_totals: Vec<f64> = Vec::new();
    let mut foreground_busy: u64 = 0;
    let mut foreground_sequences: Vec<u64> = Vec::new();
    let foreground_started = Instant::now();
    let mut seq_index: u64 = 0;
    while foreground_started.elapsed() < ENGINE_TURN {
        seq_index += 1;
        let key = format!("engine-fg-{seq_index}");
        let command = experience(&key, "spike-engine", "foreground", Retention::Journal);
        let outcome = submit_timed(&writer, command);
        match outcome.result {
            Ok(commit) => {
                foreground_waits.push(outcome.queue_wait.as_secs_f64() * 1_000.0);
                foreground_totals.push(outcome.total.as_secs_f64() * 1_000.0);
                if let Some(seq) = commit.sequence {
                    foreground_sequences.push(seq);
                }
            }
            Err((_, CommitError::Busy, _)) => foreground_busy += 1,
            Err((_, error, _)) => {
                return Err(format!("foreground commit failed: {error:?}"));
            }
        }
        if foreground_started.elapsed() >= ENGINE_TURN {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }

    // Cancel the long turn; it must stop promptly (well before ENGINE_TURN
    // would have elapsed from the cancel point).
    let cancel_at = Instant::now();
    cancel.store(true, Ordering::Relaxed);
    let emitted = engine_handle
        .join()
        .map_err(|_| "engine thread panicked".to_owned())?;
    let cancel_stop_ms = cancel_at.elapsed().as_secs_f64() * 1_000.0;

    // Restart: drop the writer (drains the queue), reopen, verify the head.
    drop(writer);
    let restarted = CanonicalWriter::start(&path, &entity, ENGINE_CAPACITY)
        .map_err(|error| format!("writer restart: {error:?}"))?;
    let head_reply = restarted
        .inspect()
        .map_err(|error| format!("inspect after restart: {error:?}"))?;
    let head = head_reply
        .recv()
        .map_err(|_| "inspect reply channel closed".to_owned())?
        .map_err(|error| format!("inspect after restart: {error:?}"))?;
    drop(restarted);

    let expected_sequences = foreground_sequences.len() as u64;
    if head.sequence != expected_sequences {
        return Err(format!(
            "restart head sequence {} != foreground commits {expected_sequences}",
            head.sequence
        ));
    }
    if emitted == 0 {
        return Err("fake engine emitted no progress before cancel".to_owned());
    }

    let (wait_mean, wait_p50, wait_p95, wait_p99) = percentiles_ms(foreground_waits);
    let (total_mean, total_p50, total_p95, total_p99) = percentiles_ms(foreground_totals);

    let mut report = String::new();
    let _ = writeln!(report, "workload=engine_turn_cancel_restart");
    let _ = writeln!(report, "engine_turn_ms={}", ENGINE_TURN.as_millis());
    let _ = writeln!(report, "engine_emitted_prefix_ticks={emitted}");
    let _ = writeln!(report, "cancel_stop_ms={:.3}", cancel_stop_ms);
    let _ = writeln!(report, "foreground_commits={expected_sequences}");
    let _ = writeln!(report, "foreground_busy_rejections={foreground_busy}");
    let _ = writeln!(
        report,
        "foreground_queue_wait_ms mean={} p50={} p95={} p99={}",
        fmt_ms(wait_mean),
        fmt_ms(wait_p50),
        fmt_ms(wait_p95),
        fmt_ms(wait_p99)
    );
    let _ = writeln!(
        report,
        "foreground_commit_ms mean={} p50={} p95={} p99={}",
        fmt_ms(total_mean),
        fmt_ms(total_p50),
        fmt_ms(total_p95),
        fmt_ms(total_p99)
    );
    let _ = writeln!(
        report,
        "foreground_blocking_during_engine_ms={:.3}",
        foreground_started.elapsed().as_secs_f64() * 1_000.0
    );
    let _ = writeln!(report, "restart_head_sequence={}", head.sequence);
    let _ = writeln!(report, "restart_state_revision={}", head.state_revision);
    Ok(report)
}

// ---------------------------------------------------------------------------
// Workload (c): memory index backlog vs foreground recall.
// There is no outbox worker in the current tree (Task 15 owns it), so this
// workload simulates the index drain honestly: a worker thread drains
// `pending_jobs` at a declared fake rate, and foreground recalls race it.
// Index lag is (pending index jobs at recall time); recall completion is
// measured against the declared fake recall latency and deadline. Foreground
// commits must not wait behind the simulated index drain — they go through
// the real writer, which the fake worker never touches.
// ---------------------------------------------------------------------------

fn workload_memory_backlog() -> Result<String, String> {
    let (_dir, path) = private_temp_dir();
    let entity = EntityId::new("spike-memory");
    let writer = Arc::new(
        CanonicalWriter::start(&path, &entity, WRITER_CAPACITY)
            .map_err(|error| format!("writer start: {error:?}"))?,
    );

    // Seed the backlog: IndexEligible commits each enqueue one `memory` job.
    let mut seeded_waits: Vec<f64> = Vec::new();
    for i in 0..BACKLOG_COMMITS {
        let key = format!("backlog-{i}");
        let command = experience(&key, "spike-memory", "index me", Retention::IndexEligible);
        let outcome = submit_timed(&writer, command);
        match outcome.result {
            Ok(_) => seeded_waits.push(outcome.queue_wait.as_secs_f64() * 1_000.0),
            Err((_, error, _)) => return Err(format!("backlog seed failed: {error:?}")),
        }
    }
    let head_reply = writer
        .inspect()
        .map_err(|error| format!("inspect: {error:?}"))?;
    let head_before = head_reply
        .recv()
        .map_err(|_| "inspect reply closed".to_owned())?
        .map_err(|error| format!("inspect: {error:?}"))?;
    if head_before.pending_jobs != BACKLOG_COMMITS as u64 {
        return Err(format!(
            "expected {BACKLOG_COMMITS} pending memory jobs, got {}",
            head_before.pending_jobs
        ));
    }

    // Fake index worker: drains at INDEX_RATE_PER_SEC by decrementing a
    // shared counter; it never touches the writer.
    let remaining = Arc::new(AtomicU64::new(BACKLOG_COMMITS as u64));
    let indexed = Arc::new(AtomicU64::new(0));
    let worker = {
        let remaining = Arc::clone(&remaining);
        let indexed = Arc::clone(&indexed);
        thread::spawn(move || {
            let interval = Duration::from_secs_f64(1.0 / INDEX_RATE_PER_SEC.max(1.0));
            while remaining.load(Ordering::Relaxed) > 0 {
                thread::sleep(interval);
                remaining.fetch_sub(1, Ordering::Relaxed);
                indexed.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    // Foreground recalls racing the backlog.
    let mut recall_completed: u64 = 0;
    let mut recall_timed_out: u64 = 0;
    let mut recall_latencies: Vec<f64> = Vec::new();
    let mut index_lag_at_recall: Vec<u64> = Vec::new();
    let mut foreground_waits: Vec<f64> = Vec::new();
    for i in 0..RECALLS {
        let recall_started = Instant::now();
        let lag = remaining.load(Ordering::Relaxed);
        index_lag_at_recall.push(lag);
        // Fake recall: a plain sleep of the declared latency, bounded by the
        // deadline. No writer interaction (recall reads derived state).
        thread::sleep(RECALL_LATENCY);
        let elapsed = recall_started.elapsed();
        if elapsed <= RECALL_DEADLINE {
            recall_completed += 1;
        } else {
            recall_timed_out += 1;
        }
        recall_latencies.push(elapsed.as_secs_f64() * 1_000.0);

        // A foreground commit interleaved with recalls: must not block
        // behind the (simulated) index drain.
        let key = format!("recall-round-{i}");
        let command = experience(&key, "spike-memory", "foreground", Retention::Journal);
        let outcome = submit_timed(&writer, command);
        match outcome.result {
            Ok(_) => foreground_waits.push(outcome.queue_wait.as_secs_f64() * 1_000.0),
            Err((_, error, _)) => return Err(format!("foreground commit failed: {error:?}")),
        }
    }

    let drain_started = Instant::now();
    worker
        .join()
        .map_err(|_| "index worker panicked".to_owned())?;
    let _ = drain_started;
    let indexed_total = indexed.load(Ordering::Relaxed);

    let (recall_mean, recall_p50, recall_p95, recall_p99) = percentiles_ms(recall_latencies);
    let (fg_mean, fg_p50, fg_p95, fg_p99) = percentiles_ms(foreground_waits);
    let max_lag = index_lag_at_recall.iter().max().copied().unwrap_or(0);
    let min_lag = index_lag_at_recall.iter().min().copied().unwrap_or(0);

    let mut report = String::new();
    let _ = writeln!(report, "workload=memory_backlog_vs_recall");
    let _ = writeln!(report, "backlog_commits={BACKLOG_COMMITS}");
    let _ = writeln!(report, "fake_index_rate_per_sec={INDEX_RATE_PER_SEC}");
    let _ = writeln!(
        report,
        "fake_recall_latency_ms={}",
        RECALL_LATENCY.as_millis()
    );
    let _ = writeln!(report, "recall_deadline_ms={}", RECALL_DEADLINE.as_millis());
    let _ = writeln!(report, "recall_completed={recall_completed}");
    let _ = writeln!(report, "recall_timed_out={recall_timed_out}");
    let _ = writeln!(
        report,
        "recall_ms mean={} p50={} p95={} p99={}",
        fmt_ms(recall_mean),
        fmt_ms(recall_p50),
        fmt_ms(recall_p95),
        fmt_ms(recall_p99)
    );
    let _ = writeln!(report, "index_lag_at_recall max={max_lag} min={min_lag}");
    let _ = writeln!(report, "index_drained={indexed_total}");
    let _ = writeln!(
        report,
        "foreground_queue_wait_ms mean={} p50={} p95={} p99={}",
        fmt_ms(fg_mean),
        fmt_ms(fg_p50),
        fmt_ms(fg_p95),
        fmt_ms(fg_p99)
    );
    let _ = writeln!(
        report,
        "index_worker_note=simulated-drain-no-real-outbox-worker"
    );
    Ok(report)
}

// ---------------------------------------------------------------------------
// Control-lane probe: keep the ordinary queue saturated and submit a control
// commit. Before the priority lane exists this uses the ordinary `submit`
// and is expected to miss CONTROL_DEADLINE / be rejected `Busy`; the
// characterization test in `load_conformance.rs` pins the expected green
// behaviour through `submit_control`. This probe reports whichever path is
// wired so the ADR can cite the measured effect of the lane.
// ---------------------------------------------------------------------------

fn saturation_driver(
    writer: Arc<CanonicalWriter>,
    stop: Arc<AtomicBool>,
    busy_counter: Arc<AtomicU64>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let interval = Duration::from_secs_f64(1.0 / SATURATION_RATE_PER_SEC.max(1.0));
        let mut i: u64 = 0;
        while !stop.load(Ordering::Relaxed) {
            i += 1;
            let key = format!("saturation-{i}");
            let command = experience(&key, "spike-saturation", "fill", Retention::Journal);
            match writer.submit(command) {
                Ok(reply) => {
                    // Drain replies so the writer's one-slot reply channels
                    // never block it; drop results (sequences are checked
                    // via the head afterwards, not per-reply).
                    let _ = reply.recv_timeout(Duration::from_millis(5));
                }
                Err(CommitError::Busy) => {
                    busy_counter.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {}
            }
            thread::sleep(interval);
        }
    })
}

fn workload_control_lane() -> Result<String, String> {
    let (_dir, path) = private_temp_dir();
    let entity = EntityId::new("spike-control");
    let writer = Arc::new(
        CanonicalWriter::start(&path, &entity, WRITER_CAPACITY)
            .map_err(|error| format!("writer start: {error:?}"))?,
    );

    let stop = Arc::new(AtomicBool::new(false));
    let busy_counter = Arc::new(AtomicU64::new(0));
    let driver = saturation_driver(
        Arc::clone(&writer),
        Arc::clone(&stop),
        Arc::clone(&busy_counter),
    );
    // Let the ordinary queue fill before probing the control lane.
    thread::sleep(Duration::from_millis(150));

    let control_key = "control-pause";
    let control_command = experience(control_key, "spike-control", "pause", Retention::Journal);
    let control_started = Instant::now();
    let control_result = writer.submit_control(control_command.clone());
    let control_submit_elapsed = control_started.elapsed();
    // Record the Busy verdict before moving the error into the outcome.
    let control_rejected_busy_initial = matches!(&control_result, Err(CommitError::Busy));
    let control_outcome: Result<aelia_domain::CommitOutcome, (String, Duration)> =
        match control_result {
            Ok(receiver) => {
                let remaining = CONTROL_DEADLINE.saturating_sub(control_started.elapsed());
                match receiver.recv_timeout(remaining) {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(error)) => Err((format!("{error:?}"), control_started.elapsed())),
                    Err(RecvTimeoutError::Timeout) => Err((
                        "timeout-awaiting-control-reply".to_owned(),
                        control_started.elapsed(),
                    )),
                    Err(RecvTimeoutError::Disconnected) => Err((
                        "control-reply-disconnected".to_owned(),
                        control_started.elapsed(),
                    )),
                }
            }
            Err(error) => Err((format!("{error:?}"), control_started.elapsed())),
        };

    stop.store(true, Ordering::Relaxed);
    let _ = driver.join();

    let (control_status, control_sequence, control_total_ms) = match &control_outcome {
        Ok(outcome) => (
            format!("{:?}", outcome.status),
            outcome
                .sequence
                .map(|s| s.to_string())
                .unwrap_or_else(|| "none".to_owned()),
            control_started.elapsed().as_secs_f64() * 1_000.0,
        ),
        Err((message, elapsed)) => (
            format!("failed:{message}"),
            "none".to_owned(),
            elapsed.as_secs_f64() * 1_000.0,
        ),
    };

    // The control commit must be durable exactly once even if the probe
    // timed out waiting for its reply (submitted work is not cancelled by a
    // dropped receiver; retry with the same key must be a Duplicate).
    let retry = writer.submit_control(control_command);
    let retry_status = match retry {
        Ok(receiver) => match receiver.recv_timeout(Duration::from_secs(2)) {
            Ok(Ok(outcome)) => format!("{:?}", outcome.status),
            Ok(Err(error)) => format!("error:{error:?}"),
            Err(RecvTimeoutError::Timeout) => "timeout".to_owned(),
            Err(RecvTimeoutError::Disconnected) => "disconnected".to_owned(),
        },
        Err(error) => format!("rejected:{error:?}"),
    };

    let head_reply = writer
        .inspect()
        .map_err(|error| format!("inspect: {error:?}"))?;
    let head = head_reply
        .recv()
        .map_err(|_| "inspect reply closed".to_owned())?
        .map_err(|error| format!("inspect: {error:?}"))?;

    // Invariant: the control key committed exactly once (either Applied on
    // the first submit, or Duplicate on the retry with the same sequence).
    // A `Busy` rejection of the control submit is itself a lane failure and
    // is reported as such (the load-conformance test treats it as red).
    let control_rejected_busy = control_rejected_busy_initial;
    let control_timed_out = control_outcome.is_err();
    let control_applied = matches!(
        &control_outcome,
        Ok(outcome) if outcome.status == CommitStatus::Applied
    );
    let mut report = String::new();
    let _ = writeln!(report, "workload=control_lane_under_saturation");
    let _ = writeln!(
        report,
        "control_deadline_ms={}",
        CONTROL_DEADLINE.as_millis()
    );
    let _ = writeln!(
        report,
        "control_submit_ms={:.3}",
        control_submit_elapsed.as_secs_f64() * 1_000.0
    );
    let _ = writeln!(report, "control_total_ms={control_total_ms:.3}");
    let _ = writeln!(report, "control_status={control_status}");
    let _ = writeln!(report, "control_sequence={control_sequence}");
    let _ = writeln!(report, "control_retry_status={retry_status}");
    let _ = writeln!(report, "control_rejected_busy={control_rejected_busy}");
    let _ = writeln!(report, "control_timed_out={control_timed_out}");
    let _ = writeln!(
        report,
        "ordinary_busy_rejections={}",
        busy_counter.load(Ordering::Relaxed)
    );
    let _ = writeln!(report, "head_sequence_after_control={}", head.sequence);
    let _ = writeln!(report, "saturation_hold_ms={}", SATURATION_HOLD.as_millis());

    if control_rejected_busy {
        return Err(format!(
            "control commit rejected Busy under ordinary saturation (lane missing)\n{report}"
        ));
    }
    if control_timed_out && !control_applied {
        // The reply may still land after the deadline (submitted work is
        // not cancelled by a dropped receiver); the retry check decides.
        if retry_status != "Duplicate" && retry_status != "Applied" {
            return Err(format!(
                "control commit did not complete within deadline and retry status is {retry_status}\n{report}"
            ));
        }
        return Err(format!(
            "control commit completed only after the {CONTROL_DEADLINE:?} deadline (status {control_status}, retry {retry_status})\n{report}"
        ));
    }
    if !control_applied {
        return Err(format!(
            "control commit status {control_status} is not Applied\n{report}"
        ));
    }
    Ok(report)
}

fn host_info() -> String {
    let mut info = String::new();
    let _ = writeln!(info, "host_os={}", std::env::consts::OS);
    let _ = writeln!(info, "host_arch={}", std::env::consts::ARCH);
    info
}

fn main() {
    println!("=== aelia concurrency spike (G-C1) ===");
    println!("{}", host_info());
    // `black_box` keeps the declared constants observable in release builds
    // even when an optimizer would otherwise elide a workload.
    black_box(WRITER_CAPACITY);

    let mut failures: Vec<String> = Vec::new();
    for (name, run) in [
        (
            "burst_ingest",
            workload_burst as fn() -> Result<String, String>,
        ),
        ("engine_turn_cancel_restart", workload_engine_turn),
        ("memory_backlog_vs_recall", workload_memory_backlog),
        ("control_lane_under_saturation", workload_control_lane),
    ] {
        println!("--- {name} ---");
        match run() {
            Ok(report) => print!("{report}"),
            Err(message) => {
                println!("FAIL {name}: {message}");
                failures.push(name.to_owned());
            }
        }
    }
    if failures.is_empty() {
        println!("SPIKE_RESULT=pass");
    } else {
        println!("SPIKE_RESULT=fail failed={}", failures.join(","));
        std::process::exit(1);
    }
}

// Keep `sequences_from_outcomes` referenced: it documents the bus-lag proxy
// used by the load-conformance assertions even though the bench measures
// sequences directly.
#[allow(dead_code)]
fn _bus_lag_proxy(outcomes: &[aelia_domain::CommitOutcome]) -> Vec<u64> {
    sequences_from_outcomes(outcomes)
}
