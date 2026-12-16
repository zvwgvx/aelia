#[path = "support/perception_load.rs"]
mod load;
mod support;

#[test]
#[ignore = "local synthetic perception load; run with --release --ignored and inspect timing"]
fn single_runtime_three_transports_ingress_load() {
    let directory = support::private_temp();
    let sample = load::sample(directory.path());
    println!("{sample:?}\n{}", sample.timings);
    assert_eq!(sample.timings.samples, sample.completed);
    assert_eq!(sample.offered, 1_000);
    assert!(sample.elapsed_s >= 9.9);
    assert_eq!(sample.gaps, 1, "no historical checkpoint on cold boot");
    assert!(sample.p50_ms <= sample.p95_ms);
    assert!(sample.discord_admission_to_decision_p95_ms <= sample.p99_ms);
    assert!(sample.offered_p95_ms.is_finite());
    assert!(sample.passes_ingress());
}
