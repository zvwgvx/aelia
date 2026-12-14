use aelia_core::{
    context::{Evidence, Scope},
    investigation::{
        Budget, InvestigationRequest, InvestigationStop, MemoryError, MemoryRead, investigate,
    },
};

#[test]
fn investigation_deduplicates_sources_and_stops_on_no_gain() {
    let scope = Scope::new("local", "room");
    let owned = Evidence::new("one", 1, scope.clone(), "one relevant fact");
    let mut provider = Fixture {
        batches: vec![vec![owned.clone()], vec![owned]].into_iter(),
        calls: 0,
    };
    let output = investigate(
        &mut provider,
        InvestigationRequest {
            scope,
            query: "fixture",
            budget: Budget {
                steps: 4,
                evidence_bytes: 128,
            },
        },
        || true,
    );
    assert_eq!(output.stop, InvestigationStop::NoGain);
    assert_eq!(provider.calls, 2);
    assert_eq!(output.evidence.len(), 1);
}

#[test]
fn revocation_after_provider_returns_drops_results_and_stops() {
    let scope = Scope::new("local", "room");
    let owned = Evidence::new("one", 1, scope.clone(), "must not escape after revocation");
    let mut provider = Fixture {
        batches: vec![vec![owned]].into_iter(),
        calls: 0,
    };
    let mut checks = [true, false].into_iter();
    let output = investigate(
        &mut provider,
        InvestigationRequest {
            scope,
            query: "fixture",
            budget: Budget {
                steps: 2,
                evidence_bytes: 256,
            },
        },
        || checks.next().unwrap_or(false),
    );
    assert_eq!(output.stop, InvestigationStop::Cancelled);
    assert!(output.evidence.is_empty());
    assert_eq!(provider.calls, 1);
}

#[test]
fn investigation_does_not_return_foreign_rows_or_exceed_caller_budget() {
    let scope = Scope::new("local", "room");
    let foreign = Evidence::new(
        "other",
        1,
        Scope::new("local", "foreign"),
        "foreign evidence",
    );
    let owned = Evidence::new("one", 1, scope.clone(), "one fact");
    let mut provider = Fixture {
        batches: vec![vec![foreign, owned]].into_iter(),
        calls: 0,
    };
    let output = investigate(
        &mut provider,
        InvestigationRequest {
            scope,
            query: "fixture",
            budget: Budget {
                steps: 1,
                evidence_bytes: 64,
            },
        },
        || true,
    );
    assert_eq!(output.stop, InvestigationStop::StepBudget);
    assert_eq!(provider.calls, 1);
    assert_eq!(
        output
            .evidence
            .iter()
            .map(Evidence::source)
            .collect::<Vec<_>>(),
        vec![("one", 1)]
    );
}

struct Fixture {
    batches: std::vec::IntoIter<Vec<Evidence>>,
    calls: usize,
}
impl MemoryRead for Fixture {
    fn recall(
        &mut self,
        _scope: &Scope,
        _query: &str,
        _seen: &[(&str, u64)],
    ) -> Result<Vec<Evidence>, MemoryError> {
        self.calls += 1;
        Ok(self.batches.next().unwrap_or_default())
    }
}
