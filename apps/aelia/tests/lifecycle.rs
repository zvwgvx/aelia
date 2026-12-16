use aelia_core::lifecycle::{Availability, Capability, Lifecycle, LifecycleState};

#[test]
fn missing_optional_provider_only_blocks_its_capability() {
    let mut lifecycle = Lifecycle::new(false);
    assert_eq!(lifecycle.state(), LifecycleState::Booting);
    lifecycle.begin_recovery().unwrap();
    assert!(!lifecycle.allows(Capability::LocalText));
    lifecycle
        .finish_recovery(Availability {
            canonical_store: true,
            authority: true,
            engine: false,
        })
        .unwrap();
    assert_eq!(lifecycle.state(), LifecycleState::Degraded);
    assert!(lifecycle.allows(Capability::LocalText));
    assert!(!lifecycle.allows(Capability::Reasoning));
}

#[test]
fn optional_engine_recovery_reopens_reasoning_without_blocking_local_text() {
    let mut lifecycle = Lifecycle::new(false);
    let healthy = Availability {
        canonical_store: true,
        authority: true,
        engine: true,
    };
    lifecycle.begin_recovery().unwrap();
    lifecycle
        .finish_recovery(Availability {
            engine: false,
            ..healthy
        })
        .unwrap();
    assert!(lifecycle.allows(Capability::LocalText));
    assert!(!lifecycle.allows(Capability::Reasoning));
    lifecycle.update_health(healthy);
    assert_eq!(lifecycle.state(), LifecycleState::Ready);
    assert!(lifecycle.allows(Capability::Reasoning));
}

#[test]
fn optional_recovery_does_not_override_unhealthy_required_store() {
    let mut lifecycle = Lifecycle::new(false);
    lifecycle.begin_recovery().unwrap();
    let status = Availability {
        canonical_store: true,
        authority: true,
        engine: true,
    };
    lifecycle.finish_recovery(status).unwrap();
    assert_eq!(lifecycle.state(), LifecycleState::Ready);
    lifecycle.update_health(Availability {
        canonical_store: false,
        ..status
    });
    assert_eq!(lifecycle.state(), LifecycleState::Degraded);
    assert!(!lifecycle.allows(Capability::LocalText));
    lifecycle.update_health(status);
    assert_eq!(lifecycle.state(), LifecycleState::Degraded);
    lifecycle.begin_recovery().unwrap();
    lifecycle.finish_recovery(status).unwrap();
    assert_eq!(lifecycle.state(), LifecycleState::Ready);
}

#[test]
fn pause_and_shutdown_block_new_work_despite_health_updates() {
    let mut lifecycle = Lifecycle::new(true);
    lifecycle.begin_recovery().unwrap();
    let healthy = Availability {
        canonical_store: true,
        authority: true,
        engine: true,
    };
    lifecycle.finish_recovery(healthy).unwrap();
    lifecycle.pause().unwrap();
    lifecycle.update_health(healthy);
    assert_eq!(lifecycle.state(), LifecycleState::Paused);
    assert!(!lifecycle.allows(Capability::Reasoning));
    lifecycle.drain().unwrap();
    lifecycle.update_health(healthy);
    assert_eq!(lifecycle.state(), LifecycleState::Draining);
    assert!(lifecycle.begin_recovery().is_err());
    lifecycle.stop().unwrap();
    assert_eq!(lifecycle.state(), LifecycleState::Stopped);
    assert!(!lifecycle.allows(Capability::LocalText));
}

#[test]
fn required_engine_is_not_treated_as_optional() {
    let mut lifecycle = Lifecycle::new(true);
    lifecycle.begin_recovery().unwrap();
    assert!(
        lifecycle
            .finish_recovery(Availability {
                canonical_store: true,
                authority: true,
                engine: false
            })
            .is_err()
    );
    assert!(!lifecycle.allows(Capability::LocalText));
}
