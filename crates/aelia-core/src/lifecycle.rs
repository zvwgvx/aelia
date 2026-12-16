#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Availability {
    pub canonical_store: bool,
    pub authority: bool,
    pub engine: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LifecycleState {
    Booting,
    Recovering,
    Ready,
    Degraded,
    Paused,
    Draining,
    Stopped,
}

impl LifecycleState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Booting => "booting",
            Self::Recovering => "recovering",
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Paused => "paused",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Capability {
    LocalText,
    Reasoning,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LifecycleError {
    InvalidTransition,
    RequiredDependencyUnavailable,
}

pub struct Lifecycle {
    state: LifecycleState,
    health: Availability,
    required_engine: bool,
    recovery_valid: bool,
}

impl Lifecycle {
    pub fn new(required_engine: bool) -> Self {
        Self {
            state: LifecycleState::Booting,
            health: Availability::default(),
            required_engine,
            recovery_valid: false,
        }
    }
    pub fn state(&self) -> LifecycleState {
        self.state
    }
    pub fn begin_recovery(&mut self) -> Result<(), LifecycleError> {
        if !matches!(
            self.state,
            LifecycleState::Booting | LifecycleState::Paused | LifecycleState::Degraded
        ) {
            return Err(LifecycleError::InvalidTransition);
        }
        self.recovery_valid = false;
        self.state = LifecycleState::Recovering;
        Ok(())
    }
    pub fn finish_recovery(&mut self, availability: Availability) -> Result<(), LifecycleError> {
        if self.state != LifecycleState::Recovering {
            return Err(LifecycleError::InvalidTransition);
        }
        self.health = availability;
        if !self.required_healthy() {
            self.state = LifecycleState::Degraded;
            return Err(LifecycleError::RequiredDependencyUnavailable);
        }
        self.recovery_valid = true;
        self.state = if self.health.engine {
            LifecycleState::Ready
        } else {
            LifecycleState::Degraded
        };
        Ok(())
    }
    pub fn update_health(&mut self, availability: Availability) {
        self.health = availability;
        if !self.required_healthy() {
            self.recovery_valid = false;
        }
        if self.state == LifecycleState::Ready && (!self.required_healthy() || !self.health.engine)
        {
            self.state = LifecycleState::Degraded;
        } else if self.state == LifecycleState::Degraded
            && self.recovery_valid
            && self.required_healthy()
            && self.health.engine
        {
            self.state = LifecycleState::Ready;
        }
    }
    pub fn allows(&self, capability: Capability) -> bool {
        if !matches!(self.state, LifecycleState::Ready | LifecycleState::Degraded)
            || !self.recovery_valid
            || !self.required_healthy()
        {
            return false;
        }
        match capability {
            Capability::LocalText => true,
            Capability::Reasoning => self.health.engine && self.state == LifecycleState::Ready,
        }
    }
    pub fn pause(&mut self) -> Result<(), LifecycleError> {
        if !matches!(self.state, LifecycleState::Ready | LifecycleState::Degraded) {
            return Err(LifecycleError::InvalidTransition);
        }
        self.recovery_valid = false;
        self.state = LifecycleState::Paused;
        Ok(())
    }
    pub fn drain(&mut self) -> Result<(), LifecycleError> {
        if matches!(
            self.state,
            LifecycleState::Stopped | LifecycleState::Draining
        ) {
            return Err(LifecycleError::InvalidTransition);
        }
        self.recovery_valid = false;
        self.state = LifecycleState::Draining;
        Ok(())
    }
    pub fn stop(&mut self) -> Result<(), LifecycleError> {
        if self.state != LifecycleState::Draining {
            return Err(LifecycleError::InvalidTransition);
        }
        self.state = LifecycleState::Stopped;
        Ok(())
    }
    fn required_healthy(&self) -> bool {
        self.health.canonical_store
            && self.health.authority
            && (!self.required_engine || self.health.engine)
    }
}
