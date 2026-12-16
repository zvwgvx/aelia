#[path = "../tests/support/perception_load.rs"]
mod load;

fn main() {
    let mut passed = true;
    for iteration in 1..=3 {
        let temporary = tempfile::tempdir().expect("temporary benchmark directory");
        let sample = load::sample(&temporary.path().join("store"));
        println!(
            "run={iteration} offered={} admitted={} refused={} completed={} errors={} gaps={} stalls={} elapsed_s={:.3} p50_ms={:.3} p95_ms={:.3} p99_ms={:.3} offered_p95_ms={:.3} discord_admission_to_decision_p95_ms={:.3} pause_ms={:.3} ingress_gate={}",
            sample.offered,
            sample.accepted,
            sample.refused,
            sample.completed,
            sample.errors,
            sample.gaps,
            sample.stalled_transports,
            sample.elapsed_s,
            sample.p50_ms,
            sample.p95_ms,
            sample.p99_ms,
            sample.offered_p95_ms,
            sample.discord_admission_to_decision_p95_ms,
            sample.control_ms,
            if sample.passes_ingress() {
                "pass"
            } else {
                "fail"
            }
        );
        println!("run={iteration} {}", sample.timings);
        passed &= sample.passes_ingress();
    }
    if !passed {
        std::process::exit(1);
    }
}
