//! Local presentation policy only. Claims are data transitions, not executable
//! handles; this module never renders, sends, or invokes tools.
use aelia_domain::{AttemptRef, DeliveryId, TaskId};
use std::collections::HashMap;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Destination(String);
impl Destination {
    pub fn local(console: &str) -> Self {
        Self(console.to_owned())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ResponseSlot(TaskId, u32);
impl ResponseSlot {
    pub fn new(task: TaskId, slot: u32) -> Self {
        Self(task, slot)
    }
}

pub struct Grant {
    id: String,
    destination: Destination,
    expiry: u64,
}
impl Grant {
    pub fn new(id: &str, destination: Destination, expiry: u64) -> Self {
        Self {
            id: id.to_owned(),
            destination,
            expiry,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GrantRef {
    id: String,
    revision: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeliveryState {
    Pending,
    Dispatched,
    Uncertain,
    Acknowledged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalClaim {
    id: DeliveryId,
    fence: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeliveryError {
    Unknown,
    Conflict,
    Denied,
    NotPending,
    StaleAttempt,
    InvalidReceipt,
}

struct CurrentGrant {
    grant: Grant,
    revision: u64,
    active: bool,
}
struct Delivery {
    attempt: AttemptRef,
    destination: Destination,
    grant: GrantRef,
    deadline: u64,
    state: DeliveryState,
    receipt: Option<String>,
}

#[derive(Default)]
pub struct DeliveryLedger {
    grants: HashMap<String, CurrentGrant>,
    slots: HashMap<ResponseSlot, DeliveryId>,
    deliveries: HashMap<u64, Delivery>,
    next: u64,
}

impl DeliveryLedger {
    pub fn set_grant(&mut self, grant: Grant) -> Result<GrantRef, DeliveryError> {
        if grant.id.is_empty() || grant.destination.0.is_empty() {
            return Err(DeliveryError::Denied);
        }
        let previous = self
            .grants
            .get(&grant.id)
            .map_or(0, |current| current.revision);
        let revision = previous.checked_add(1).ok_or(DeliveryError::Conflict)?;
        let reference = GrantRef {
            id: grant.id.clone(),
            revision,
        };
        self.grants.insert(
            grant.id.clone(),
            CurrentGrant {
                grant,
                revision,
                active: true,
            },
        );
        Ok(reference)
    }

    pub fn revoke(&mut self, reference: &GrantRef) -> Result<(), DeliveryError> {
        let current = self
            .grants
            .get_mut(&reference.id)
            .ok_or(DeliveryError::Denied)?;
        if current.revision != reference.revision {
            return Err(DeliveryError::Denied);
        }
        current.active = false;
        Ok(())
    }

    pub fn prepare(
        &mut self,
        slot: ResponseSlot,
        attempt: AttemptRef,
        destination: Destination,
        grant: GrantRef,
        deadline: u64,
    ) -> Result<DeliveryId, DeliveryError> {
        if slot.0 != attempt.task_id || attempt.fence == 0 {
            return Err(DeliveryError::StaleAttempt);
        }
        if let Some(id) = self.slots.get(&slot) {
            let record = &self.deliveries[&id.0];
            return if record.attempt == attempt
                && record.destination == destination
                && record.grant == grant
                && record.deadline == deadline
            {
                Ok(*id)
            } else {
                Err(DeliveryError::Conflict)
            };
        }
        if !self.grants.get(&grant.id).is_some_and(|current| {
            current.active
                && current.revision == grant.revision
                && current.grant.destination == destination
        }) {
            return Err(DeliveryError::Denied);
        }
        self.next = self.next.checked_add(1).ok_or(DeliveryError::Conflict)?;
        let id = DeliveryId(self.next);
        self.slots.insert(slot, id);
        self.deliveries.insert(
            id.0,
            Delivery {
                attempt,
                destination,
                grant,
                deadline,
                state: DeliveryState::Pending,
                receipt: None,
            },
        );
        Ok(id)
    }

    pub fn claim(
        &mut self,
        id: DeliveryId,
        current_attempt: AttemptRef,
        destination: &Destination,
        now: u64,
    ) -> Result<LocalClaim, DeliveryError> {
        let record = self
            .deliveries
            .get_mut(&id.0)
            .ok_or(DeliveryError::Unknown)?;
        if record.state != DeliveryState::Pending {
            return Err(DeliveryError::NotPending);
        }
        if current_attempt != record.attempt {
            return Err(DeliveryError::StaleAttempt);
        }
        if destination != &record.destination
            || now >= record.deadline
            || !self.grants.get(&record.grant.id).is_some_and(|current| {
                current.active
                    && current.revision == record.grant.revision
                    && current.grant.destination == *destination
                    && now < current.grant.expiry
            })
        {
            return Err(DeliveryError::Denied);
        }
        record.state = DeliveryState::Dispatched;
        Ok(LocalClaim {
            id,
            fence: current_attempt.fence,
        })
    }

    pub fn mark_uncertain(&mut self, claim: LocalClaim) -> Result<(), DeliveryError> {
        let record = self.claimed(claim)?;
        if record.state == DeliveryState::Acknowledged {
            return Err(DeliveryError::Conflict);
        }
        record.state = DeliveryState::Uncertain;
        Ok(())
    }

    pub fn acknowledge(&mut self, claim: LocalClaim, receipt: &str) -> Result<(), DeliveryError> {
        if receipt.is_empty() || receipt.len() > 128 {
            return Err(DeliveryError::InvalidReceipt);
        }
        let record = self.claimed(claim)?;
        if let Some(previous) = &record.receipt {
            return if previous == receipt {
                Ok(())
            } else {
                Err(DeliveryError::Conflict)
            };
        }
        record.state = DeliveryState::Acknowledged;
        record.receipt = Some(receipt.into());
        Ok(())
    }

    pub fn state(&self, id: DeliveryId) -> Option<DeliveryState> {
        self.deliveries.get(&id.0).map(|record| record.state)
    }

    fn claimed(&mut self, claim: LocalClaim) -> Result<&mut Delivery, DeliveryError> {
        let record = self
            .deliveries
            .get_mut(&claim.id.0)
            .ok_or(DeliveryError::Unknown)?;
        if claim.fence != record.attempt.fence || record.state == DeliveryState::Pending {
            return Err(DeliveryError::StaleAttempt);
        }
        Ok(record)
    }
}
