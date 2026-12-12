use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::engine_v2::foundation::{
    AdmissionRejection, AllocationId, EngineV2Error, InstanceId, ResourceId, Tick, TokenId,
};

use super::arbiter::{
    append_allocation_signature, AdmissionDecision, Allocation, Arbiter, BufferDrop, ResourceDelta,
    ResourceSignature,
};
use super::demand::{CapacityVector, ResourceDemand};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum BufferOverflowPolicy {
    Backpressure,
    DropNewest,
    DropOldest,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum BufferRecordStatus {
    Queued,
    DropPending,
    DropNotified,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BufferRecord {
    pub(super) allocation: Allocation,
    pub(super) token: TokenId,
    pub(super) status: BufferRecordStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BufferQueueEdit {
    pub(super) allocation: AllocationId,
    pub(super) before_position: Option<usize>,
    pub(super) after_position: Option<usize>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BufferRecordEdit {
    pub(super) allocation: AllocationId,
    pub(super) before: Option<BufferRecord>,
    pub(super) after: Option<BufferRecord>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct BufferPendingDropEdit {
    pub(super) allocation: AllocationId,
    pub(super) before: bool,
    pub(super) after: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BufferTransitionPlan {
    pub(super) now_before: Tick,
    pub(super) now_after: Tick,
    pub(super) queue: Vec<BufferQueueEdit>,
    pub(super) records: Vec<BufferRecordEdit>,
    pub(super) pending_drops: Vec<BufferPendingDropEdit>,
    pub(super) next_boundary: Option<Tick>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum BufferAdmissionDisposition {
    Queued {
        position: usize,
    },
    DropNewest {
        dropped: BufferDrop,
    },
    DropOldest {
        dropped: BufferDrop,
        position: usize,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BufferAdmissionPlan {
    pub(super) allocation: Allocation,
    pub(super) disposition: BufferAdmissionDisposition,
    pub(super) transition: BufferTransitionPlan,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BufferCompletionDisposition {
    Dequeued { position: usize },
    DropNotified,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BufferCompletionPlan {
    pub(super) released: Allocation,
    pub(super) disposition: BufferCompletionDisposition,
    pub(super) transition: BufferTransitionPlan,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BufferAdvancePlan {
    pub(super) completed: Vec<AllocationId>,
    pub(super) dropped: Vec<BufferDrop>,
    pub(super) transition: BufferTransitionPlan,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BufferArbiter {
    pub(super) resource: ResourceId,
    pub(super) capacity: usize,
    pub(super) policy: BufferOverflowPolicy,
    pub(super) now: Tick,
    pub(super) queue: VecDeque<AllocationId>,
    pub(super) records: BTreeMap<AllocationId, BufferRecord>,
    pub(super) pending_drops: BTreeSet<AllocationId>,
}

impl BufferArbiter {
    pub fn new(
        resource: ResourceId,
        capacity: usize,
        policy: BufferOverflowPolicy,
    ) -> Result<Self, EngineV2Error> {
        if capacity == 0 {
            return Err(EngineV2Error::ModelValidation(format!(
                "buffer resource {} must have positive capacity",
                resource.0
            )));
        }
        Ok(Self {
            resource,
            capacity,
            policy,
            now: Tick::ZERO,
            queue: VecDeque::new(),
            records: BTreeMap::new(),
            pending_drops: BTreeSet::new(),
        })
    }

    pub fn front(&self) -> Option<(AllocationId, TokenId)> {
        let allocation = *self.queue.front()?;
        self.records
            .get(&allocation)
            .map(|record| (allocation, record.token))
    }

    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn tokens(&self) -> Vec<TokenId> {
        self.queue
            .iter()
            .filter_map(|allocation| self.records.get(allocation).map(|record| record.token))
            .collect()
    }

    pub fn status(&self, allocation: AllocationId) -> Result<BufferRecordStatus, EngineV2Error> {
        self.records
            .get(&allocation)
            .map(|record| record.status)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "resource-query",
                message: format!("allocation {} has no buffer record", allocation.0),
            })
    }

    pub(super) fn validate_canonical_state(&self) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::ModelValidation(message.to_string());
        let queue = self.queue.iter().copied().collect::<Vec<_>>();
        if queue.len() > self.capacity
            || queue.windows(2).any(|pair| pair[0] >= pair[1])
            || queue.iter().copied().collect::<BTreeSet<_>>().len() != queue.len()
        {
            return Err(invalid(
                "buffer queue diverges from global allocation admission order",
            ));
        }
        let queued_records = self
            .records
            .iter()
            .filter_map(|(allocation, record)| {
                (record.status == BufferRecordStatus::Queued).then_some(*allocation)
            })
            .collect::<BTreeSet<_>>();
        if queued_records != queue.iter().copied().collect::<BTreeSet<_>>() {
            return Err(invalid("buffer queue and queued records diverge"));
        }
        let pending_records = self
            .records
            .iter()
            .filter_map(|(allocation, record)| {
                (record.status == BufferRecordStatus::DropPending).then_some(*allocation)
            })
            .collect::<BTreeSet<_>>();
        if pending_records != self.pending_drops {
            return Err(invalid("buffer pending-drop records and frontier diverge"));
        }
        let mut tokens = BTreeSet::new();
        for (allocation, record) in &self.records {
            if record.allocation.id != *allocation
                || record.allocation.resource != self.resource
                || record.allocation.capacity != CapacityVector::ZERO
                || record.allocation.lane.is_some()
                || record.allocation.lock.is_some()
                || !tokens.insert(record.token)
            {
                return Err(invalid(
                    "buffer record has a noncanonical allocation or token",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn plan_admission(
        &self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<BufferAdmissionPlan, EngineV2Error> {
        if self.records.contains_key(&id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        let token = self
            .validate_demand(demand)
            .map_err(EngineV2Error::ModelValidation)?;
        let allocation = Allocation {
            id,
            resource: self.resource,
            instance,
            capacity: CapacityVector::ZERO,
            lane: None,
            lock: None,
            affinity: demand.affinity.clone(),
            started_at: now,
        };
        let queued_record = BufferRecord {
            allocation: allocation.clone(),
            token,
            status: BufferRecordStatus::Queued,
        };

        if self.queue.len() < self.capacity {
            let position = self.queue.len();
            return Ok(BufferAdmissionPlan {
                allocation,
                disposition: BufferAdmissionDisposition::Queued { position },
                transition: BufferTransitionPlan {
                    now_before: self.now,
                    now_after: self.now,
                    queue: vec![BufferQueueEdit {
                        allocation: id,
                        before_position: None,
                        after_position: Some(position),
                    }],
                    records: vec![BufferRecordEdit {
                        allocation: id,
                        before: None,
                        after: Some(queued_record),
                    }],
                    pending_drops: Vec::new(),
                    next_boundary: self.next_internal_boundary(self.now),
                },
            });
        }

        match self.policy {
            BufferOverflowPolicy::Backpressure => Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::BufferUnavailable {
                    resource: self.resource,
                },
            )),
            BufferOverflowPolicy::DropNewest => {
                let dropped = BufferDrop {
                    allocation: id,
                    token,
                };
                Ok(BufferAdmissionPlan {
                    allocation,
                    disposition: BufferAdmissionDisposition::DropNewest { dropped },
                    transition: BufferTransitionPlan {
                        now_before: self.now,
                        now_after: self.now,
                        queue: Vec::new(),
                        records: vec![BufferRecordEdit {
                            allocation: id,
                            before: None,
                            after: Some(BufferRecord {
                                status: BufferRecordStatus::DropPending,
                                ..queued_record
                            }),
                        }],
                        pending_drops: vec![BufferPendingDropEdit {
                            allocation: id,
                            before: self.pending_drops.contains(&id),
                            after: true,
                        }],
                        next_boundary: Some(self.now),
                    },
                })
            }
            BufferOverflowPolicy::DropOldest => {
                let oldest =
                    self.queue
                        .front()
                        .copied()
                        .ok_or_else(|| EngineV2Error::KernelInvariant {
                            phase: "buffer-overflow",
                            message: "full buffer has no oldest token".to_string(),
                        })?;
                let oldest_record = self.records.get(&oldest).cloned().ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "buffer-overflow",
                        message: format!("allocation {} has no buffer record", oldest.0),
                    }
                })?;
                let mut dropped_record = oldest_record.clone();
                dropped_record.status = BufferRecordStatus::DropPending;
                let position = self.queue.len() - 1;
                Ok(BufferAdmissionPlan {
                    allocation,
                    disposition: BufferAdmissionDisposition::DropOldest {
                        dropped: BufferDrop {
                            allocation: oldest,
                            token: oldest_record.token,
                        },
                        position,
                    },
                    transition: BufferTransitionPlan {
                        now_before: self.now,
                        now_after: self.now,
                        queue: vec![
                            BufferQueueEdit {
                                allocation: oldest,
                                before_position: Some(0),
                                after_position: None,
                            },
                            BufferQueueEdit {
                                allocation: id,
                                before_position: None,
                                after_position: Some(position),
                            },
                        ],
                        records: vec![
                            BufferRecordEdit {
                                allocation: oldest,
                                before: Some(oldest_record),
                                after: Some(dropped_record),
                            },
                            BufferRecordEdit {
                                allocation: id,
                                before: None,
                                after: Some(queued_record),
                            },
                        ],
                        pending_drops: vec![BufferPendingDropEdit {
                            allocation: oldest,
                            before: self.pending_drops.contains(&oldest),
                            after: true,
                        }],
                        next_boundary: Some(self.now),
                    },
                })
            }
        }
    }

    pub(super) fn plan_completion(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<BufferCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let record = self.records.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("allocation {} has no buffer record", allocation.0),
            }
        })?;
        let (disposition, queue) = match record.status {
            BufferRecordStatus::Queued => {
                if self.queue.front().copied() != Some(allocation) {
                    return Err(EngineV2Error::AdmissionRejected(
                        AdmissionRejection::BufferUnavailable {
                            resource: self.resource,
                        },
                    ));
                }
                (
                    BufferCompletionDisposition::Dequeued { position: 0 },
                    vec![BufferQueueEdit {
                        allocation,
                        before_position: Some(0),
                        after_position: None,
                    }],
                )
            }
            BufferRecordStatus::DropPending => {
                return Err(EngineV2Error::AdmissionRejected(
                    AdmissionRejection::BufferUnavailable {
                        resource: self.resource,
                    },
                ));
            }
            BufferRecordStatus::DropNotified => {
                (BufferCompletionDisposition::DropNotified, Vec::new())
            }
        };
        let pending_drop =
            self.pending_drops
                .contains(&allocation)
                .then_some(BufferPendingDropEdit {
                    allocation,
                    before: true,
                    after: false,
                });
        let pending_remains = self
            .pending_drops
            .iter()
            .any(|pending| *pending != allocation);
        Ok(BufferCompletionPlan {
            released: record.allocation.clone(),
            disposition,
            transition: BufferTransitionPlan {
                now_before: self.now,
                now_after: self.now,
                queue,
                records: vec![BufferRecordEdit {
                    allocation,
                    before: Some(record),
                    after: None,
                }],
                pending_drops: pending_drop.into_iter().collect(),
                next_boundary: pending_remains.then_some(self.now),
            },
        })
    }

    pub(super) fn plan_cancellation(
        &self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<BufferCompletionPlan, EngineV2Error> {
        self.require_current_tick(now)?;
        let record = self.records.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-cancellation",
                message: format!("allocation {} has no buffer record", allocation.0),
            }
        })?;
        let queue = if record.status == BufferRecordStatus::Queued {
            let (front, back) = self.queue.as_slices();
            let position = front
                .binary_search(&allocation)
                .ok()
                .or_else(|| {
                    back.binary_search(&allocation)
                        .ok()
                        .map(|position| front.len() + position)
                })
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "resource-cancellation",
                    message: format!(
                        "queued allocation {} has no canonical buffer position",
                        allocation.0
                    ),
                })?;
            vec![BufferQueueEdit {
                allocation,
                before_position: Some(position),
                after_position: None,
            }]
        } else {
            Vec::new()
        };
        let pending_drop =
            self.pending_drops
                .contains(&allocation)
                .then_some(BufferPendingDropEdit {
                    allocation,
                    before: true,
                    after: false,
                });
        let pending_remains = self.pending_drops.len() > usize::from(pending_drop.is_some());
        Ok(BufferCompletionPlan {
            released: record.allocation.clone(),
            disposition: if queue.is_empty() {
                BufferCompletionDisposition::DropNotified
            } else {
                BufferCompletionDisposition::Dequeued {
                    position: queue[0]
                        .before_position
                        .expect("queued cancellation has position"),
                }
            },
            transition: BufferTransitionPlan {
                now_before: self.now,
                now_after: self.now,
                queue,
                records: vec![BufferRecordEdit {
                    allocation,
                    before: Some(record),
                    after: None,
                }],
                pending_drops: pending_drop.into_iter().collect(),
                next_boundary: pending_remains.then_some(self.now),
            },
        })
    }

    pub(super) fn plan_claim(
        &self,
        required_tokens: &[TokenId],
        released_tokens: &[TokenId],
        now: Tick,
    ) -> Result<(Vec<Allocation>, BufferTransitionPlan), EngineV2Error> {
        self.require_current_tick(now)?;
        if required_tokens.is_empty()
            || released_tokens.is_empty()
            || released_tokens.len() > required_tokens.len()
            || released_tokens != &required_tokens[..released_tokens.len()]
        {
            return Err(EngineV2Error::ModelValidation(
                "buffer claim must release a nonempty prefix of a nonempty context".to_string(),
            ));
        }

        let context = self
            .queue
            .iter()
            .take(required_tokens.len())
            .copied()
            .collect::<Vec<_>>();
        let observed = context
            .iter()
            .map(|allocation| {
                self.records
                    .get(allocation)
                    .filter(|record| record.status == BufferRecordStatus::Queued)
                    .map(|record| record.token)
            })
            .collect::<Option<Vec<_>>>();
        if observed.as_deref() != Some(required_tokens) {
            return Err(EngineV2Error::AdmissionRejected(
                AdmissionRejection::BufferUnavailable {
                    resource: self.resource,
                },
            ));
        }

        let mut released = Vec::with_capacity(released_tokens.len());
        let mut queue = Vec::with_capacity(released_tokens.len());
        let mut records = Vec::with_capacity(released_tokens.len());
        for (position, allocation) in context.into_iter().take(released_tokens.len()).enumerate() {
            let record = self.records.get(&allocation).cloned().ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "buffer-claim",
                    message: format!("allocation {} lost its buffer record", allocation.0),
                }
            })?;
            released.push(record.allocation.clone());
            queue.push(BufferQueueEdit {
                allocation,
                before_position: Some(position),
                after_position: None,
            });
            records.push(BufferRecordEdit {
                allocation,
                before: Some(record),
                after: None,
            });
        }
        Ok((
            released,
            BufferTransitionPlan {
                now_before: self.now,
                now_after: self.now,
                queue,
                records,
                pending_drops: Vec::new(),
                next_boundary: self.next_internal_boundary(self.now),
            },
        ))
    }

    pub(super) fn plan_advance_to(&self, target: Tick) -> Result<BufferAdvancePlan, EngineV2Error> {
        if target < self.now {
            return Err(EngineV2Error::TimeRegression {
                current: self.now.raw(),
                requested: target.raw(),
            });
        }
        if !self.pending_drops.is_empty() && target > self.now {
            return Err(EngineV2Error::BoundaryCrossed {
                boundary: self.now.raw(),
                requested: target.raw(),
            });
        }
        let completed = self.pending_drops.iter().copied().collect::<Vec<_>>();
        let mut dropped = Vec::with_capacity(completed.len());
        let mut records = Vec::with_capacity(completed.len());
        for allocation in &completed {
            let before = self.records.get(allocation).cloned().ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "buffer-boundary",
                    message: format!("allocation {} has no buffer record", allocation.0),
                }
            })?;
            dropped.push(BufferDrop {
                allocation: *allocation,
                token: before.token,
            });
            let mut after = before.clone();
            after.status = BufferRecordStatus::DropNotified;
            if before != after {
                records.push(BufferRecordEdit {
                    allocation: *allocation,
                    before: Some(before),
                    after: Some(after),
                });
            }
        }
        Ok(BufferAdvancePlan {
            completed: completed.clone(),
            dropped,
            transition: BufferTransitionPlan {
                now_before: self.now,
                now_after: target,
                queue: Vec::new(),
                records,
                pending_drops: completed
                    .into_iter()
                    .map(|allocation| BufferPendingDropEdit {
                        allocation,
                        before: true,
                        after: false,
                    })
                    .collect(),
                next_boundary: None,
            },
        })
    }

    fn validate_demand(&self, demand: &ResourceDemand) -> Result<TokenId, String> {
        if demand.resource != self.resource {
            return Err(format!(
                "demand targets resource {} but buffer owns {}",
                demand.resource.0, self.resource.0
            ));
        }
        if demand.capacity != CapacityVector::ZERO
            || demand.preferred_lane.is_some()
            || demand.service.is_some()
            || demand.lock.is_some()
            || demand.route.is_some()
            || demand.batch.is_some()
        {
            return Err("buffer demand contains incompatible resource metadata".to_string());
        }
        demand
            .token
            .ok_or_else(|| "buffer demand is missing a token id".to_string())
    }

    fn require_current_tick(&self, requested: Tick) -> Result<(), EngineV2Error> {
        if requested == self.now {
            Ok(())
        } else {
            Err(EngineV2Error::ModelValidation(format!(
                "buffer {} is at tick {} but operation requested tick {}; advance the global boundary first",
                self.resource.0,
                self.now.raw(),
                requested.raw()
            )))
        }
    }

    fn mark_dropped(&mut self, allocation: AllocationId) -> Result<(), EngineV2Error> {
        let record =
            self.records
                .get_mut(&allocation)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "buffer-overflow",
                    message: format!("allocation {} has no buffer record", allocation.0),
                })?;
        record.status = BufferRecordStatus::DropPending;
        self.pending_drops.insert(allocation);
        Ok(())
    }
}

impl Arbiter for BufferArbiter {
    fn resource_id(&self) -> ResourceId {
        self.resource
    }

    fn can_admit(&self, demand: &ResourceDemand) -> AdmissionDecision {
        let token = match self.validate_demand(demand) {
            Ok(token) => token,
            Err(reason) => {
                return AdmissionDecision::Fault(EngineV2Error::ModelValidation(reason));
            }
        };
        if self.records.values().any(|record| record.token == token) {
            return AdmissionDecision::Rejected(AdmissionRejection::OwnershipUnavailable {
                resource: self.resource,
            });
        }
        if self.queue.len() < self.capacity || self.policy != BufferOverflowPolicy::Backpressure {
            AdmissionDecision::Prepared(())
        } else {
            AdmissionDecision::Rejected(AdmissionRejection::BufferUnavailable {
                resource: self.resource,
            })
        }
    }

    fn prepare_admission(
        &self,
        _instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> AdmissionDecision {
        let outcome = self.can_admit(demand);
        if matches!(&outcome, AdmissionDecision::Fault(_)) {
            return outcome;
        }
        if now != self.now {
            return AdmissionDecision::Rejected(AdmissionRejection::TimingUnavailable {
                resource: self.resource,
                current: self.now,
                requested: now,
            });
        }
        outcome
    }

    fn admit(
        &mut self,
        id: AllocationId,
        instance: InstanceId,
        demand: &ResourceDemand,
        now: Tick,
    ) -> Result<Allocation, EngineV2Error> {
        if self.records.contains_key(&id) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "resource-admission",
                message: format!("duplicate allocation id {}", id.0),
            });
        }
        self.prepare_admission(instance, demand, now)
            .into_result()?;
        let token = self
            .validate_demand(demand)
            .map_err(EngineV2Error::ModelValidation)?;
        let allocation = Allocation {
            id,
            resource: self.resource,
            instance,
            capacity: CapacityVector::ZERO,
            lane: None,
            lock: None,
            affinity: demand.affinity.clone(),
            started_at: now,
        };
        self.records.insert(
            id,
            BufferRecord {
                allocation: allocation.clone(),
                token,
                status: BufferRecordStatus::Queued,
            },
        );

        if self.queue.len() < self.capacity {
            self.queue.push_back(id);
        } else {
            match self.policy {
                BufferOverflowPolicy::Backpressure => {
                    self.records.remove(&id);
                    return Err(EngineV2Error::AdmissionRejected(
                        AdmissionRejection::BufferUnavailable {
                            resource: self.resource,
                        },
                    ));
                }
                BufferOverflowPolicy::DropNewest => self.mark_dropped(id)?,
                BufferOverflowPolicy::DropOldest => {
                    let oldest =
                        self.queue
                            .pop_front()
                            .ok_or_else(|| EngineV2Error::KernelInvariant {
                                phase: "buffer-overflow",
                                message: "full buffer has no oldest token".to_string(),
                            })?;
                    self.mark_dropped(oldest)?;
                    self.queue.push_back(id);
                }
            }
        }
        Ok(allocation)
    }

    fn complete(
        &mut self,
        allocation: AllocationId,
        now: Tick,
    ) -> Result<ResourceDelta, EngineV2Error> {
        self.require_current_tick(now)?;
        let record = self.records.get(&allocation).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "resource-completion",
                message: format!("allocation {} has no buffer record", allocation.0),
            }
        })?;
        match record.status {
            BufferRecordStatus::Queued => {
                if self.queue.front().copied() != Some(allocation) {
                    return Err(EngineV2Error::AdmissionRejected(
                        AdmissionRejection::BufferUnavailable {
                            resource: self.resource,
                        },
                    ));
                }
                self.queue.pop_front();
            }
            BufferRecordStatus::DropPending => {
                return Err(EngineV2Error::AdmissionRejected(
                    AdmissionRejection::BufferUnavailable {
                        resource: self.resource,
                    },
                ));
            }
            BufferRecordStatus::DropNotified => {}
        }
        self.records.remove(&allocation);
        self.pending_drops.remove(&allocation);
        Ok(ResourceDelta {
            released: vec![record.allocation],
            next_boundary: self.next_internal_boundary(now),
            ..ResourceDelta::default()
        })
    }

    fn advance_to(&mut self, target: Tick) -> Result<ResourceDelta, EngineV2Error> {
        if target < self.now {
            return Err(EngineV2Error::TimeRegression {
                current: self.now.raw(),
                requested: target.raw(),
            });
        }
        if !self.pending_drops.is_empty() && target > self.now {
            return Err(EngineV2Error::BoundaryCrossed {
                boundary: self.now.raw(),
                requested: target.raw(),
            });
        }
        self.now = target;
        let completed = self.pending_drops.iter().copied().collect::<Vec<_>>();
        let mut dropped = Vec::with_capacity(completed.len());
        for allocation in &completed {
            let record =
                self.records
                    .get_mut(allocation)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "buffer-boundary",
                        message: format!("allocation {} has no buffer record", allocation.0),
                    })?;
            dropped.push(BufferDrop {
                allocation: *allocation,
                token: record.token,
            });
            record.status = BufferRecordStatus::DropNotified;
        }
        self.pending_drops.clear();
        Ok(ResourceDelta {
            completed,
            dropped,
            next_boundary: None,
            ..ResourceDelta::default()
        })
    }

    fn next_internal_boundary(&self, _now: Tick) -> Option<Tick> {
        (!self.pending_drops.is_empty()).then_some(self.now)
    }

    fn normalized_signature(&self) -> ResourceSignature {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.resource.0.to_le_bytes());
        bytes.extend_from_slice(&(self.capacity as u64).to_le_bytes());
        bytes.push(match self.policy {
            BufferOverflowPolicy::Backpressure => 0,
            BufferOverflowPolicy::DropNewest => 1,
            BufferOverflowPolicy::DropOldest => 2,
        });
        bytes.extend_from_slice(&self.now.raw().to_le_bytes());
        bytes.extend_from_slice(&(self.queue.len() as u64).to_le_bytes());
        for allocation in &self.queue {
            bytes.extend_from_slice(&allocation.0.to_le_bytes());
        }
        bytes.extend_from_slice(&(self.records.len() as u64).to_le_bytes());
        for (allocation, record) in &self.records {
            bytes.extend_from_slice(&allocation.0.to_le_bytes());
            append_allocation_signature(&record.allocation, &mut bytes);
            bytes.extend_from_slice(&record.token.0.to_le_bytes());
            bytes.push(match record.status {
                BufferRecordStatus::Queued => 0,
                BufferRecordStatus::DropPending => 1,
                BufferRecordStatus::DropNotified => 2,
            });
        }
        bytes.extend_from_slice(&(self.pending_drops.len() as u64).to_le_bytes());
        for allocation in &self.pending_drops {
            bytes.extend_from_slice(&allocation.0.to_le_bytes());
        }
        ResourceSignature(bytes)
    }
}

#[cfg(test)]
#[path = "../tests/resource/buffer.rs"]
mod tests;
