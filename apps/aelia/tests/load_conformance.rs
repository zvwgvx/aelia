//! G-C1 load-conformance characterization tests (Task 2 of the v0.4.0 plan).
//!
//! These tests are `#[ignore]`d: they measure the real `CanonicalWriter`
//! against declared fake workloads (burst ingest, long engine turn with
//! cancel/restart, memory backlog vs foreground recall, and the control
//! priority lane under ordinary saturation). They use only local temp
//! stores and fake latency; no provider or network call is made.
//!
//! Run explicitly:
//!   cargo test --offline --locked -p aelia --test load_conformance -- --ignored --nocapture
//!
//! The default `cargo test --workspace` skips them. Numbers feed ADR G-C1
//! in `docs/architecture/adr-rust-stack.md`; they are a single-host,
//! single-run sample, not a capacity claim.

mod support;

use aelia_domain::{CanonicalCommand, CommitError, CommitStatus, EntityId, Retention};
use aelia_infra::storage::CanonicalWriter;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::thread;
use std::time::{Duration, Instant};

/// Writer capacity for the conformance store (mirrors the `init` value).
const CAPACITY: usize = 16;
/// Control commits must complete well inside this bound under saturation.
const CONTROL_DEADLINE: Duration = Duration::from_millis(500);

fn experience(key: &str, source: &str, text: &str, retention: Retention) -> CanonicalCommand {
    CanonicalCommand::Experience {
        key: key.to_owned(),
        source: source.to_owned(),
        text: text.to_owned(),
        retention,
    }
}

fn start_writer() -> (tempfile::TempDir, std::path::PathBuf, Arc<CanonicalWriter>) {
    let dir = support::private_temp();
    let path = dir.path().to_owned();
    let writer = Arc::new(
        CanonicalWriter::start(&path, &EntityId::new("load-conformance"), CAPACITY).unwrap(),
    );
    (dir, path, writer)
}

fn recv_outcome(
    receiver: std::sync::mpsc::Receiver<Result<aelia_domain::CommitOutcome, CommitError>>,
    timeout: Duration,
) -> Result<aelia_domain::CommitOutcome, String> {
    match receiver.recv_timeout(timeout) {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(error)) => Err(format!("commit error: {error:?}")),
        Err(RecvTimeoutError::Timeout) => Err("timeout awaiting commit reply".to_owned()),
        Err(RecvTimeoutError::Disconnected) => Err("commit reply channel disconnected".to_owned()),
    }
}

fn submit_and_wait(
    writer: &CanonicalWriter,
    command: CanonicalCommand,
    timeout: Duration,
) -> Result<aelia_domain::CommitOutcome, String> {
    let receiver = writer
        .submit(command)
        .map_err(|error| format!("submit rejected: {error:?}"))?;
    recv_outcome(receiver, timeout)
}

fn head(writer: &CanonicalWriter) -> aelia_domain::CanonicalHead {
    let receiver = writer.inspect().expect("inspect accepted");
    receiver
        .recv()
        .expect("inspect reply")
        .expect("inspect result")
}

/// Keeps the ordinary lane saturated so a control commit submitted through
/// the ordinary lane would be rejected `Busy` or wait behind the queue.
fn saturation_driver(
    writer: Arc<CanonicalWriter>,
    stop: Arc<AtomicBool>,
    busy: Arc<AtomicU64>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut i: u64 = 0;
        while !stop.load(Ordering::Relaxed) {
            i += 1;
            let key = format!("load-saturation-{i}");
            let command = experience(&key, "load-conformance", "fill", Retention::Journal);
            match writer.submit(command) {
                Ok(receiver) => {
                    let _ = receiver.recv_timeout(Duration::from_millis(5));
                }
                Err(CommitError::Busy) => {
                    busy.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {}
            }
            thread::sleep(Duration::from_micros(200));
        }
    })
}

/// Characterization: a control commit (pause/revoke-class) completes under
/// ordinary saturation and is durable exactly once. This is red while the
/// writer has a single shared lane: the control submit is rejected `Busy`
/// (or waits behind the full ordinary queue) instead of taking the
/// reserved control lane.
#[test]
#[ignore = "G-C1 spike measurement; run explicitly with --ignored"]
fn control_commit_completes_under_ordinary_saturation() {
    let (_dir, _path, writer) = start_writer();
    let stop = Arc::new(AtomicBool::new(false));
    let busy = Arc::new(AtomicU64::new(0));
    let driver = saturation_driver(Arc::clone(&writer), Arc::clone(&stop), Arc::clone(&busy));
    // Let the ordinary queue fill before probing the control lane.
    thread::sleep(Duration::from_millis(200));

    let command = experience(
        "control-pause",
        "load-conformance",
        "pause",
        Retention::Journal,
    );
    let started = Instant::now();
    let outcome = writer
        .submit_control(command.clone())
        .expect("control submit must not be rejected Busy under saturation");
    let committed = recv_outcome(outcome, CONTROL_DEADLINE)
        .expect("control commit must complete within the deadline under saturation");
    let elapsed = started.elapsed();
    assert!(
        elapsed <= CONTROL_DEADLINE,
        "control commit took {elapsed:?}, deadline {CONTROL_DEADLINE:?}"
    );
    assert_eq!(committed.status, CommitStatus::Applied);
    let sequence = committed.sequence.expect("control commit has a sequence");

    // Exactly-once logical commitment: retrying the same control key with
    // the same payload returns Duplicate with the original sequence.
    let retry = writer
        .submit_control(command)
        .expect("control retry must be accepted");
    let duplicate =
        recv_outcome(retry, Duration::from_secs(2)).expect("control retry must complete");
    assert_eq!(duplicate.status, CommitStatus::Duplicate);
    assert_eq!(duplicate.sequence, Some(sequence));

    stop.store(true, Ordering::Relaxed);
    let _ = driver.join();
    let final_head = head(&writer);
    assert!(final_head.sequence >= sequence);
    eprintln!(
        "control_commit: elapsed_ms={:.3} sequence={sequence} ordinary_busy={}",
        elapsed.as_secs_f64() * 1_000.0,
        busy.load(Ordering::Relaxed)
    );
}

/// Workload (a) conformance: a burst of retained ingest commits all apply
/// exactly once, sequences are contiguous, and `Busy` rejections (the
/// backpressure signal) are counted rather than silently dropped.
#[test]
#[ignore = "G-C1 spike measurement; run explicitly with --ignored"]
fn burst_ingest_applies_exactly_once_with_contiguous_sequences() {
    let (_dir, _path, writer) = start_writer();
    const PRODUCERS: usize = 4;
    const PER_PRODUCER: usize = 125;
    let mut handles = Vec::new();
    for producer in 0..PRODUCERS {
        let writer = Arc::clone(&writer);
        handles.push(thread::spawn(move || {
            let mut sequences = Vec::with_capacity(PER_PRODUCER);
            let mut busy: u64 = 0;
            for i in 0..PER_PRODUCER {
                let key = format!("burst-{producer}-{i}");
                let command = experience(
                    &key,
                    "load-conformance",
                    "burst payload",
                    Retention::IndexEligible,
                );
                let mut attempts = 0;
                loop {
                    attempts += 1;
                    match writer.submit(command.clone()) {
                        Ok(receiver) => {
                            let outcome = recv_outcome(receiver, Duration::from_secs(10)).unwrap();
                            assert_eq!(outcome.status, CommitStatus::Applied);
                            sequences.push(outcome.sequence.expect("applied sequence"));
                            break;
                        }
                        Err(CommitError::Busy) => {
                            busy += 1;
                            assert!(attempts < 200, "commit starved by repeated Busy");
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(error) => panic!("unexpected submit error: {error:?}"),
                    }
                }
            }
            (sequences, busy)
        }));
    }
    let mut all: Vec<u64> = Vec::new();
    let mut total_busy: u64 = 0;
    for handle in handles {
        let (sequences, busy) = handle.join().expect("producer thread");
        all.extend(sequences);
        total_busy += busy;
    }
    let expected = (PRODUCERS * PER_PRODUCER) as u64;
    assert_eq!(all.len() as u64, expected);
    all.sort_unstable();
    for (index, sequence) in all.iter().enumerate() {
        assert_eq!(
            *sequence,
            index as u64 + 1,
            "sequences must be contiguous from 1"
        );
    }
    let final_head = head(&writer);
    assert_eq!(final_head.sequence, expected);
    assert_eq!(
        final_head.pending_jobs, expected,
        "each index-eligible commit enqueues one memory job"
    );
    eprintln!("burst_ingest: commits={expected} busy_rejections={total_busy}");
}

/// Workload (b) conformance: foreground commits are not blocked by a long
/// fake engine turn (the engine runs off the writer thread), cancel stops
/// the turn promptly, and the head survives a writer restart.
#[test]
#[ignore = "G-C1 spike measurement; run explicitly with --ignored"]
fn long_engine_turn_does_not_block_foreground_commits_and_survives_restart() {
    let (_dir, path, writer) = start_writer();
    let cancel = Arc::new(AtomicBool::new(false));
    let emitted = Arc::new(AtomicU64::new(0));
    let engine = {
        let cancel = Arc::clone(&cancel);
        let emitted = Arc::clone(&emitted);
        thread::spawn(move || {
            let started = Instant::now();
            while started.elapsed() < Duration::from_secs(2) && !cancel.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(10));
                emitted.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    let mut foreground: u64 = 0;
    let mut waits: Vec<f64> = Vec::new();
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(2) {
        foreground += 1;
        let key = format!("fg-{foreground}");
        let command = experience(&key, "load-conformance", "foreground", Retention::Journal);
        let submit_started = Instant::now();
        let mut attempts = 0;
        loop {
            attempts += 1;
            match writer.submit(command.clone()) {
                Ok(receiver) => {
                    let outcome = recv_outcome(receiver, Duration::from_secs(5)).unwrap();
                    assert_eq!(outcome.status, CommitStatus::Applied);
                    waits.push(submit_started.elapsed().as_secs_f64() * 1_000.0);
                    break;
                }
                Err(CommitError::Busy) => {
                    assert!(attempts < 200, "foreground commit starved");
                    thread::sleep(Duration::from_millis(2));
                }
                Err(error) => panic!("unexpected submit error: {error:?}"),
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        foreground > 0,
        "foreground made no progress beside the engine turn"
    );

    let cancel_started = Instant::now();
    cancel.store(true, Ordering::Relaxed);
    engine.join().expect("engine thread");
    let cancel_stop = cancel_started.elapsed();
    assert!(
        cancel_stop < Duration::from_millis(500),
        "cancelled engine turn took {cancel_stop:?} to stop"
    );
    assert!(emitted.load(Ordering::Relaxed) > 0);

    // Restart the writer on the same store; head must match exactly.
    let before = head(&writer);
    assert_eq!(before.sequence, foreground);
    drop(writer);
    let restarted = Arc::new(
        CanonicalWriter::start(&path, &EntityId::new("load-conformance"), CAPACITY).unwrap(),
    );
    let after = head(&restarted);
    assert_eq!(after.sequence, before.sequence);
    assert_eq!(after.state_revision, before.state_revision);
    eprintln!(
        "engine_turn: foreground_commits={foreground} cancel_stop_ms={:.3} max_foreground_submit_ms={:.3}",
        cancel_stop.as_secs_f64() * 1_000.0,
        waits.iter().copied().fold(0.0_f64, f64::max)
    );
}

/// Workload (c) conformance: foreground commits stay responsive while a
/// (simulated) memory index backlog drains; the backlog count is read from
/// the real outbox head, not invented.
#[test]
#[ignore = "G-C1 spike measurement; run explicitly with --ignored"]
fn foreground_recall_path_stays_responsive_behind_index_backlog() {
    let (_dir, _path, writer) = start_writer();
    const BACKLOG: usize = 200;
    for i in 0..BACKLOG {
        let key = format!("backlog-{i}");
        let command = experience(
            &key,
            "load-conformance",
            "index me",
            Retention::IndexEligible,
        );
        let outcome = submit_and_wait(&writer, command, Duration::from_secs(10)).unwrap();
        assert_eq!(outcome.status, CommitStatus::Applied);
    }
    let seeded = head(&writer);
    assert_eq!(seeded.pending_jobs, BACKLOG as u64);
    assert_eq!(seeded.sequence, BACKLOG as u64);

    // Simulated index drain at a declared fake rate; foreground work races it.
    let remaining = Arc::new(AtomicU64::new(BACKLOG as u64));
    let worker = {
        let remaining = Arc::clone(&remaining);
        thread::spawn(move || {
            while remaining.load(Ordering::Relaxed) > 0 {
                thread::sleep(Duration::from_millis(10));
                remaining.fetch_sub(1, Ordering::Relaxed);
            }
        })
    };

    let mut max_submit_ms: f64 = 0.0;
    for i in 0..20 {
        let key = format!("recall-round-{i}");
        let command = experience(&key, "load-conformance", "foreground", Retention::Journal);
        let started = Instant::now();
        let outcome = submit_and_wait(&writer, command, Duration::from_secs(5)).unwrap();
        assert_eq!(outcome.status, CommitStatus::Applied);
        max_submit_ms = max_submit_ms.max(started.elapsed().as_secs_f64() * 1_000.0);
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "foreground commit blocked behind index backlog: {:?}",
            started.elapsed()
        );
    }
    worker.join().expect("index worker");
    let final_head = head(&writer);
    assert_eq!(
        final_head.pending_jobs, BACKLOG as u64,
        "simulated drain must not mutate the real outbox"
    );
    assert_eq!(final_head.sequence, (BACKLOG + 20) as u64);
    eprintln!("memory_backlog: backlog={BACKLOG} max_foreground_submit_ms={max_submit_ms:.3}");
}
