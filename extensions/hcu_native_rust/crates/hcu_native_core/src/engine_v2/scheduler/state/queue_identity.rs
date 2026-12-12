use std::collections::BTreeMap;

use crate::engine_v2::foundation::queue::{PublicQueueOrigin, QueueIdentity, SourceQueueOrigin};

use super::{
    delta_invariant, EngineV2Error, InstanceId, OwnershipKey, OwnershipRecord, RuntimeInstance,
    ScheduledEvent, SequenceId, TemplateId, Tick,
};

impl SourceQueueOrigin {
    pub const fn from_runtime(runtime: &RuntimeInstance, template: TemplateId) -> Self {
        Self {
            job: runtime.identity.job,
            template,
            iteration: runtime.identity.iteration,
            branch: runtime.identity.branch,
            attempt: runtime.identity.attempt,
            enqueue_instance: runtime.id,
        }
    }
}

impl QueueIdentity {
    pub const fn source(
        runtime: &RuntimeInstance,
        template: TemplateId,
        enqueued_at: Tick,
        sequence: SequenceId,
    ) -> Self {
        Self {
            enqueued_at,
            sequence,
            origin: PublicQueueOrigin::Source(SourceQueueOrigin::from_runtime(runtime, template)),
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum CanonicalSequenceOrigin {
    Event(ScheduledEvent),
    Policy {
        instance: InstanceId,
        enqueued_at: Tick,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct BatchAuthorityRole {
    requires_frontier: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SequenceOriginClaims {
    origin: CanonicalSequenceOrigin,
    frontier: bool,
    policy: bool,
    batch_authority: Option<BatchAuthorityRole>,
}

#[derive(Clone, Copy)]
enum SequenceClaim {
    Frontier,
    Policy,
    BatchAuthority(BatchAuthorityRole),
}

pub(super) struct SequenceDomainValidator {
    event_policy: BTreeMap<SequenceId, SequenceOriginClaims>,
    public: BTreeMap<SequenceId, QueueIdentity>,
    source_identities: BTreeMap<SourceQueueOrigin, QueueIdentity>,
    source_claimants: BTreeMap<SourceQueueOrigin, InstanceId>,
    source_deferred_claimants: BTreeMap<SourceQueueOrigin, InstanceId>,
    source_ownerships: BTreeMap<SourceQueueOrigin, (OwnershipKey, TemplateId)>,
    next_event_policy: SequenceId,
    next_public: SequenceId,
}

impl SequenceDomainValidator {
    pub(super) fn new(
        next_event_policy: SequenceId,
        next_public: SequenceId,
    ) -> Result<Self, EngineV2Error> {
        if next_public.0 == 0 {
            return Err(delta_invariant(
                "public queue sequence counter is not one-based",
            ));
        }
        Ok(Self {
            event_policy: BTreeMap::new(),
            public: BTreeMap::new(),
            source_identities: BTreeMap::new(),
            source_claimants: BTreeMap::new(),
            source_deferred_claimants: BTreeMap::new(),
            source_ownerships: BTreeMap::new(),
            next_event_policy,
            next_public,
        })
    }

    fn register_event_policy(
        &mut self,
        sequence: SequenceId,
        origin: CanonicalSequenceOrigin,
        claim: SequenceClaim,
    ) -> Result<(), EngineV2Error> {
        if sequence >= self.next_event_policy {
            return Err(delta_invariant(
                "global sequence does not exceed visible event/policy origins",
            ));
        }
        let claims = self
            .event_policy
            .entry(sequence)
            .or_insert_with(|| SequenceOriginClaims {
                origin: origin.clone(),
                frontier: false,
                policy: false,
                batch_authority: None,
            });
        if claims.origin != origin {
            return Err(delta_invariant(
                "event/policy sequence aliases unrelated canonical origins",
            ));
        }
        match claim {
            SequenceClaim::Frontier if !claims.frontier && !claims.policy => {
                claims.frontier = true;
            }
            SequenceClaim::Policy
                if !claims.policy && !claims.frontier && claims.batch_authority.is_none() =>
            {
                claims.policy = true;
            }
            SequenceClaim::BatchAuthority(authority)
                if claims.batch_authority.is_none() && !claims.policy =>
            {
                claims.batch_authority = Some(authority);
            }
            _ => {
                return Err(delta_invariant(
                    "event/policy sequence has malformed claimant multiplicity",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn frontier_event(&mut self, event: &ScheduledEvent) -> Result<(), EngineV2Error> {
        self.register_event_policy(
            event.key.sequence,
            CanonicalSequenceOrigin::Event(event.clone()),
            SequenceClaim::Frontier,
        )
    }

    pub(super) fn policy(
        &mut self,
        sequence: SequenceId,
        instance: InstanceId,
        enqueued_at: Tick,
    ) -> Result<(), EngineV2Error> {
        self.register_event_policy(
            sequence,
            CanonicalSequenceOrigin::Policy {
                instance,
                enqueued_at,
            },
            SequenceClaim::Policy,
        )
    }

    pub(super) fn batch_authority(
        &mut self,
        event: &ScheduledEvent,
        requires_frontier: bool,
    ) -> Result<(), EngineV2Error> {
        self.register_event_policy(
            event.key.sequence,
            CanonicalSequenceOrigin::Event(event.clone()),
            SequenceClaim::BatchAuthority(BatchAuthorityRole { requires_frontier }),
        )
    }

    pub(super) fn finish(self) -> Result<(), EngineV2Error> {
        for claims in self.event_policy.values() {
            if let Some(authority) = claims.batch_authority {
                if claims.frontier != authority.requires_frontier {
                    return Err(delta_invariant(
                        "batch completion sequence has malformed authority/frontier roles",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn public(&mut self, identity: QueueIdentity) -> Result<(), EngineV2Error> {
        if identity.sequence.0 == 0 || identity.sequence >= self.next_public {
            return Err(delta_invariant(
                "global public queue sequence does not bound visible origins",
            ));
        }
        if self
            .public
            .insert(identity.sequence, identity)
            .is_some_and(|existing| existing != identity)
        {
            return Err(delta_invariant(
                "public queue sequence aliases unrelated canonical origins",
            ));
        }
        Ok(())
    }

    fn source_identity(
        &mut self,
        identity: QueueIdentity,
    ) -> Result<SourceQueueOrigin, EngineV2Error> {
        self.public(identity)?;
        let PublicQueueOrigin::Source(origin) = identity.origin else {
            return Err(delta_invariant(
                "source queue role does not have a source origin",
            ));
        };
        if self
            .source_identities
            .insert(origin, identity)
            .is_some_and(|existing| existing != identity)
        {
            return Err(delta_invariant(
                "source origin has more than one public queue identity",
            ));
        }
        Ok(origin)
    }

    pub(super) fn source_claimant(
        &mut self,
        identity: QueueIdentity,
        instance: InstanceId,
    ) -> Result<(), EngineV2Error> {
        let origin = self.source_identity(identity)?;
        if self.source_claimants.insert(origin, instance).is_some() {
            return Err(delta_invariant(
                "source origin has more than one live runtime claimant",
            ));
        }
        Ok(())
    }

    pub(super) fn source_deferred_claimant(
        &mut self,
        identity: QueueIdentity,
        instance: InstanceId,
    ) -> Result<(), EngineV2Error> {
        let origin = self.source_identity(identity)?;
        if self
            .source_deferred_claimants
            .insert(origin, instance)
            .is_some()
        {
            return Err(delta_invariant(
                "source origin has more than one deferred structural claimant",
            ));
        }
        Ok(())
    }

    pub(super) fn source_ownership(
        &mut self,
        identity: QueueIdentity,
        key: OwnershipKey,
        service: TemplateId,
    ) -> Result<(), EngineV2Error> {
        let origin = self.source_identity(identity)?;
        if self
            .source_ownerships
            .insert(origin, (key, service))
            .is_some()
        {
            return Err(delta_invariant(
                "source origin has more than one ownership service alias",
            ));
        }
        Ok(())
    }
}

pub(super) fn source_queue_matches_runtime(
    queue: QueueIdentity,
    runtime: &RuntimeInstance,
    source_template: TemplateId,
) -> bool {
    matches!(
        queue.origin,
        PublicQueueOrigin::Source(origin)
            if origin.job == runtime.identity.job
                && origin.template == source_template
                && origin.iteration == runtime.identity.iteration
                && origin.branch == runtime.identity.branch
                && origin.attempt == runtime.identity.attempt
                && origin.enqueue_instance == runtime.id
    )
}

pub(super) fn source_origin_matches_runtime_coordinate(
    queue: QueueIdentity,
    runtime: &RuntimeInstance,
) -> bool {
    matches!(
        queue.origin,
        PublicQueueOrigin::Source(origin)
            if origin.job == runtime.identity.job
                && origin.iteration == runtime.identity.iteration
                && origin.branch == runtime.identity.branch
                && origin.attempt == runtime.identity.attempt
    )
}

pub(super) fn source_queue_matches_ownership_claim(
    queue: QueueIdentity,
    runtime: &RuntimeInstance,
    ownership: &OwnershipRecord,
    enqueue_runtime: &RuntimeInstance,
    structural_coordinate_authority: bool,
) -> bool {
    if !ownership.key.authorizes_service_identity(&runtime.identity)
        || !ownership.key.matches_identity(&enqueue_runtime.identity)
        || (!structural_coordinate_authority
            && ownership.key.scope.coordinates().is_empty()
            && !source_origin_matches_runtime_coordinate(queue, runtime))
    {
        return false;
    }
    let source_template = if ownership.owner_instance == runtime.id {
        ownership
            .service_queues
            .iter()
            .find_map(|(service, alias)| (*alias == queue).then_some(*service))
    } else {
        (ownership.service_queues.get(&runtime.template) == Some(&queue))
            .then_some(runtime.template)
    };
    source_template.is_some_and(|source_template| {
        source_queue_matches_runtime(queue, enqueue_runtime, source_template)
    })
}
