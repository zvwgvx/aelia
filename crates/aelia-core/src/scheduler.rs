//! Bounded, local timer selection. Intent is not a grant and does not perform
//! any side effect. In this slice there is no self-triggering work loop.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trigger {
    Timer,
    OwnOutput,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Opportunity {
    ReviewPendingGoals,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Intention {
    opportunity: Opportunity,
}
impl Intention {
    pub fn opportunity(&self) -> Opportunity {
        self.opportunity
    }
}
pub struct Scheduler {
    cooldown: u64,
    remaining: u16,
    last: Option<u64>,
}
impl Scheduler {
    pub fn new(cooldown: u64, remaining: u16) -> Self {
        Self {
            cooldown: cooldown.max(1),
            remaining,
            last: None,
        }
    }
    pub fn choose(
        &mut self,
        trigger: Trigger,
        opportunity: Opportunity,
        now: u64,
    ) -> Option<Intention> {
        if trigger != Trigger::Timer
            || self.remaining == 0
            || self
                .last
                .is_some_and(|last| now < last || now - last < self.cooldown)
        {
            return None;
        }
        self.last = Some(now);
        self.remaining -= 1;
        Some(Intention { opportunity })
    }
}
