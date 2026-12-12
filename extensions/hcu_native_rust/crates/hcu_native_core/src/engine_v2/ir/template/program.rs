use super::{
    encode_template_ids, is_exact_dqc_lifecycle_projection, is_exact_lifecycle_repetition,
    validate_acquire_eligibility, AdaptivePredicate, Arc, BTreeMap, BTreeSet, BranchResolver,
    CanonicalSignatureSink, ConstructionContext, DqcOwnershipLifecycle, EngineV2Error, Entry,
    JobId, LoopBound, NodeTemplate, PlanningAuthority, QecPhase, QecProcessTemplate, ResourceClass,
    ResourceEligibility, ResourceId, SpawnSpec, TemplateId, WorkAmount,
};
use std::ops::{Deref, DerefMut};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct CopyOnWriteMap<K, V>(Arc<BTreeMap<K, V>>);

impl<K, V> Default for CopyOnWriteMap<K, V> {
    fn default() -> Self {
        Self(Arc::new(BTreeMap::new()))
    }
}

impl<K, V> From<BTreeMap<K, V>> for CopyOnWriteMap<K, V> {
    fn from(entries: BTreeMap<K, V>) -> Self {
        Self(Arc::new(entries))
    }
}

impl<K, V> CopyOnWriteMap<K, V> {
    fn shares_storage_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<K, V> Deref for CopyOnWriteMap<K, V> {
    type Target = BTreeMap<K, V>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<K: Clone, V: Clone> DerefMut for CopyOnWriteMap<K, V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.0)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Program {
    pub(super) templates: CopyOnWriteMap<TemplateId, NodeTemplate>,
    pub(super) roots: CopyOnWriteMap<JobId, TemplateId>,
    pub(super) acquire_eligibility: CopyOnWriteMap<TemplateId, ResourceEligibility>,
    pub(super) dqc_lifecycles: CopyOnWriteMap<TemplateId, DqcOwnershipLifecycle>,
    pub(super) qec_processes: CopyOnWriteMap<TemplateId, QecProcessTemplate>,
    pub(super) qec_phases: CopyOnWriteMap<TemplateId, (TemplateId, QecPhase)>,
    pub(super) qec_dqc_rounds: CopyOnWriteMap<TemplateId, TemplateId>,
    pub(super) planning_authority_binding: Option<PlanningAuthority>,
    pub(super) revision: u64,
}

impl Program {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn bind_planning_authority(
        &mut self,
        authority: PlanningAuthority,
    ) -> Result<(), EngineV2Error> {
        match &self.planning_authority_binding {
            Some(existing) if existing != &authority => Err(EngineV2Error::ModelValidation(
                "program is already bound to a different planning authority".to_string(),
            )),
            Some(_) => Ok(()),
            None => {
                let revision = self.next_revision()?;
                self.planning_authority_binding = Some(authority);
                self.revision = revision;
                Ok(())
            }
        }
    }

    pub(crate) const fn revision(&self) -> u64 {
        self.revision
    }

    fn next_revision(&self) -> Result<u64, EngineV2Error> {
        self.revision
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("program revision"))
    }

    pub(crate) fn planning_authority_binding(&self) -> Option<&PlanningAuthority> {
        self.planning_authority_binding.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn replace_planning_authority_binding_for_test(
        &mut self,
        authority: Option<PlanningAuthority>,
    ) {
        self.planning_authority_binding = authority;
    }

    pub fn insert(&mut self, id: TemplateId, template: NodeTemplate) -> Result<(), EngineV2Error> {
        template.validate_local()?;
        match self.templates.entry(id) {
            Entry::Vacant(entry) => {
                let revision = self
                    .revision
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("program revision"))?;
                entry.insert(template);
                self.revision = revision;
                Ok(())
            }
            Entry::Occupied(_) => Err(EngineV2Error::ModelValidation(format!(
                "duplicate template id {}",
                id.0
            ))),
        }
    }

    pub fn replace(
        &mut self,
        id: TemplateId,
        template: NodeTemplate,
    ) -> Result<NodeTemplate, EngineV2Error> {
        template.validate_local()?;
        let current = self.templates.get(&id).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("unknown template id {}", id.0))
        })?;
        if current == &template {
            return Ok(current.clone());
        }
        let revision = self.next_revision()?;
        let entry = self
            .templates
            .get_mut(&id)
            .expect("replacement endpoint was validated above");
        let previous = std::mem::replace(entry, template);
        self.revision = revision;
        Ok(previous)
    }

    pub fn set_root(&mut self, job: JobId, root: TemplateId) -> Result<(), EngineV2Error> {
        self.template(root)?;
        if self.roots.get(&job) == Some(&root) {
            return Ok(());
        }
        let revision = self.next_revision()?;
        self.roots.insert(job, root);
        self.revision = revision;
        Ok(())
    }

    pub fn set_acquire_eligibility(
        &mut self,
        template: TemplateId,
        eligibility: ResourceEligibility,
    ) -> Result<(), EngineV2Error> {
        let NodeTemplate::Acquire(acquire) = self.template(template)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} is not an acquire template",
                template.0
            )));
        };
        validate_acquire_eligibility(&eligibility, acquire.ownership.device())?;
        if self.acquire_eligibility.get(&template) == Some(&eligibility) {
            return Ok(());
        }
        let revision = self.next_revision()?;
        self.acquire_eligibility.insert(template, eligibility);
        self.revision = revision;
        Ok(())
    }

    pub fn acquire_eligibility(
        &self,
        template: TemplateId,
    ) -> Result<ResourceEligibility, EngineV2Error> {
        let NodeTemplate::Acquire(acquire) = self.template(template)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} is not an acquire template",
                template.0
            )));
        };
        Ok(self
            .acquire_eligibility
            .get(&template)
            .cloned()
            .unwrap_or(ResourceEligibility::Exact(acquire.ownership.device())))
    }

    pub(crate) fn configured_acquire_eligibility(
        &self,
        template: TemplateId,
    ) -> Result<Option<&ResourceEligibility>, EngineV2Error> {
        let NodeTemplate::Acquire(_) = self.template(template)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} is not an acquire template",
                template.0
            )));
        };
        Ok(self.acquire_eligibility.get(&template))
    }

    #[cfg(test)]
    pub(crate) fn replace_acquire_eligibility_for_test(
        &mut self,
        template: TemplateId,
        eligibility: ResourceEligibility,
    ) {
        self.acquire_eligibility.insert(template, eligibility);
    }

    pub fn register_dqc_lifecycle(
        &mut self,
        lifecycle: DqcOwnershipLifecycle,
    ) -> Result<(), EngineV2Error> {
        let NodeTemplate::Acquire(acquire) = self.template(lifecycle.acquire)? else {
            return Err(EngineV2Error::ModelValidation(
                "DQC lifecycle acquire endpoint is not an acquire template".to_string(),
            ));
        };
        let NodeTemplate::Release(release) = self.template(lifecycle.release)? else {
            return Err(EngineV2Error::ModelValidation(
                "DQC lifecycle release endpoint is not a release template".to_string(),
            ));
        };
        if lifecycle.services.is_empty()
            || lifecycle.services.windows(2).any(|pair| pair[0] == pair[1])
            || acquire.ownership != release.ownership
        {
            return Err(EngineV2Error::ModelValidation(
                "DQC lifecycle endpoints disagree on their protected ownership contract"
                    .to_string(),
            ));
        }
        for service in &lifecycle.services {
            let NodeTemplate::Operation(operation) = self.template(*service)? else {
                return Err(EngineV2Error::ModelValidation(
                    "DQC lifecycle service endpoint is not an operation template".to_string(),
                ));
            };
            if operation.scheduling.resource != ResourceClass::Dqc
                || !operation.scheduling.demands.is_empty()
            {
                return Err(EngineV2Error::ModelValidation(
                    "DQC lifecycle endpoints disagree on their protected ownership contract"
                        .to_string(),
                ));
            }
        }
        let endpoints = std::iter::once(lifecycle.acquire)
            .chain(lifecycle.services.iter().copied())
            .chain(std::iter::once(lifecycle.release))
            .collect::<Vec<_>>();
        let unique = endpoints.iter().copied().collect::<BTreeSet<_>>();
        if unique.len() != endpoints.len() {
            return Err(EngineV2Error::ModelValidation(
                "DQC lifecycle contains duplicate endpoints".to_string(),
            ));
        }
        for template in &endpoints {
            if self.dqc_lifecycles.contains_key(template) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "template {} belongs to multiple DQC ownership lifecycles",
                    template.0
                )));
            }
        }
        let revision = self.next_revision()?;
        for template in endpoints {
            self.dqc_lifecycles.insert(template, lifecycle.clone());
        }
        self.revision = revision;
        Ok(())
    }

    pub fn dqc_lifecycle(
        &self,
        template: TemplateId,
    ) -> Result<&DqcOwnershipLifecycle, EngineV2Error> {
        self.dqc_lifecycles.get(&template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "template {} has no closed DQC ownership lifecycle",
                template.0
            ))
        })
    }

    pub fn register_qec_process(
        &mut self,
        process: QecProcessTemplate,
    ) -> Result<(), EngineV2Error> {
        process.validate(self)?;
        if let Some(existing) = self.qec_processes.get(&process.root) {
            return if existing == &process {
                Ok(())
            } else {
                Err(EngineV2Error::ModelValidation(format!(
                    "QEC process root {} has conflicting authority",
                    process.root.0
                )))
            };
        }
        for (template, _) in process.phase_bindings() {
            if self.qec_phases.contains_key(&template) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "QEC phase template {} belongs to multiple processes",
                    template.0
                )));
            }
        }
        if self.qec_dqc_rounds.contains_key(&process.dqc_round) {
            return Err(EngineV2Error::ModelValidation(format!(
                "QEC DQC-round template {} belongs to multiple processes",
                process.dqc_round.0
            )));
        }
        let revision = self.next_revision()?;
        for (template, phase) in process.phase_bindings() {
            self.qec_phases.insert(template, (process.root, phase));
        }
        self.qec_dqc_rounds.insert(process.dqc_round, process.root);
        self.qec_processes.insert(process.root, process);
        self.revision = revision;
        Ok(())
    }

    pub fn qec_process(&self, root: TemplateId) -> Option<&QecProcessTemplate> {
        self.qec_processes.get(&root)
    }

    pub fn qec_phase(&self, template: TemplateId) -> Option<(TemplateId, QecPhase)> {
        self.qec_phases.get(&template).copied()
    }

    pub fn qec_process_for_dqc_round(&self, template: TemplateId) -> Option<&QecProcessTemplate> {
        self.qec_dqc_rounds
            .get(&template)
            .and_then(|root| self.qec_processes.get(root))
    }

    pub fn qec_process_count(&self) -> usize {
        self.qec_processes.len()
    }

    pub(crate) fn qec_processes(&self) -> impl Iterator<Item = &QecProcessTemplate> {
        self.qec_processes.values()
    }

    #[cfg(test)]
    pub(crate) fn replace_dqc_lifecycle_for_test(
        &mut self,
        template: TemplateId,
        lifecycle: DqcOwnershipLifecycle,
    ) {
        self.dqc_lifecycles.insert(template, lifecycle);
    }

    pub fn root(&self, job: JobId) -> Result<TemplateId, EngineV2Error> {
        self.roots.get(&job).copied().ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("job {} has no program root", job.0))
        })
    }

    pub fn template(&self, id: TemplateId) -> Result<&NodeTemplate, EngineV2Error> {
        self.templates
            .get(&id)
            .ok_or_else(|| EngineV2Error::ModelValidation(format!("unknown template id {}", id.0)))
    }

    pub(crate) fn executable_work_for_job(
        &self,
        job: JobId,
        template: TemplateId,
    ) -> Result<WorkAmount, EngineV2Error> {
        if !self.reachable_templates(job)?.contains(&template) {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} is not reachable from job {}",
                template.0, job.0
            )));
        }
        match self.template(template)? {
            NodeTemplate::Operation(operation) => Ok(operation.work),
            NodeTemplate::Transfer(transfer) => {
                Ok(WorkAmount::new(u128::from(transfer.payload_bytes)))
            }
            NodeTemplate::Acquire(_) | NodeTemplate::Release(_) => Ok(WorkAmount::ZERO),
            _ => Err(EngineV2Error::ModelValidation(format!(
                "template {} is not executable",
                template.0
            ))),
        }
    }

    pub(crate) fn executable_work_for_job_at(
        &self,
        job: JobId,
        template: TemplateId,
        iteration: u64,
    ) -> Result<WorkAmount, EngineV2Error> {
        if !self.reachable_templates(job)?.contains(&template) {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} is not reachable from job {}",
                template.0, job.0
            )));
        }
        self.executable_work_at_validated_template(template, iteration)
    }

    pub(crate) fn executable_work_at_validated_template(
        &self,
        template: TemplateId,
        iteration: u64,
    ) -> Result<WorkAmount, EngineV2Error> {
        match self.template(template)? {
            NodeTemplate::Operation(operation) => Ok(operation.effective_scalars_at(iteration)?.0),
            NodeTemplate::Transfer(transfer) => {
                Ok(WorkAmount::new(u128::from(transfer.payload_bytes)))
            }
            NodeTemplate::Acquire(_) | NodeTemplate::Release(_) => Ok(WorkAmount::ZERO),
            _ => Err(EngineV2Error::ModelValidation(format!(
                "template {} is not executable",
                template.0
            ))),
        }
    }

    pub(crate) fn is_executable(&self, template: TemplateId) -> Result<bool, EngineV2Error> {
        Ok(matches!(
            self.template(template)?,
            NodeTemplate::Operation(_)
                | NodeTemplate::Transfer(_)
                | NodeTemplate::Acquire(_)
                | NodeTemplate::Release(_)
        ))
    }

    pub(crate) fn sticky_same_base_candidates(
        &self,
        job: JobId,
        base: &str,
    ) -> Result<Vec<ResourceId>, EngineV2Error> {
        let mut expected = None::<Vec<ResourceId>>;
        for template in self.reachable_templates(job)? {
            let eligibility = match self.template(template)? {
                NodeTemplate::Operation(operation) => &operation.scheduling.eligibility,
                NodeTemplate::Acquire(_) => {
                    let Some(eligibility) = self.acquire_eligibility.get(&template) else {
                        continue;
                    };
                    eligibility
                }
                _ => continue,
            };
            let ResourceEligibility::SameBase {
                base: contract_base,
                candidates,
                sticky: true,
            } = eligibility
            else {
                continue;
            };
            if contract_base != base {
                continue;
            }
            if expected
                .as_ref()
                .is_some_and(|existing| existing != candidates)
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "job {} has contradictory sticky candidate sets for base {base}",
                    job.0
                )));
            }
            expected = Some(candidates.clone());
        }
        expected.ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "job {} has no sticky same-base contract for {base}",
                job.0
            ))
        })
    }

    fn reachable_templates(&self, job: JobId) -> Result<BTreeSet<TemplateId>, EngineV2Error> {
        self.reachable_from(self.root(job)?)
    }

    pub(crate) fn reachable_templates_by_job(
        &self,
    ) -> Result<BTreeMap<JobId, BTreeSet<TemplateId>>, EngineV2Error> {
        self.roots
            .keys()
            .copied()
            .map(|job| Ok((job, self.reachable_templates(job)?)))
            .collect()
    }

    fn reachable_from(&self, root: TemplateId) -> Result<BTreeSet<TemplateId>, EngineV2Error> {
        #[cfg(test)]
        crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint(
            |footprint| {
                footprint.program_reachability_traversals = footprint
                    .program_reachability_traversals
                    .checked_add(1)
                    .expect("test reachability traversal count fits usize");
            },
        );
        let mut reachable = BTreeSet::new();
        let mut pending = vec![root];
        while let Some(template) = pending.pop() {
            if !reachable.insert(template) {
                continue;
            }
            pending.extend(self.template(template)?.referenced_templates());
        }
        Ok(reachable)
    }

    pub(crate) fn validate_branch_binding_hints(
        &self,
        branch: TemplateId,
        hints: &BTreeMap<TemplateId, ResourceId>,
    ) -> Result<(), EngineV2Error> {
        let reachable = self.reachable_from(branch)?;
        for (template, resource) in hints {
            if !reachable.contains(template) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "binding hint template {} is not reachable from the selected branch",
                    template.0
                )));
            }
            let eligibility = match self.template(*template)? {
                NodeTemplate::Operation(operation) => operation.scheduling.eligibility.clone(),
                NodeTemplate::Acquire(_) => self.acquire_eligibility(*template)?,
                _ => {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "binding hint template {} is not a bindable operation or acquire",
                        template.0
                    )))
                }
            };
            let ResourceEligibility::SameBase { candidates, .. } = eligibility else {
                return Err(EngineV2Error::ModelValidation(format!(
                    "binding hint template {} does not use same-base eligibility",
                    template.0
                )));
            };
            if !candidates.contains(resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "binding hint for template {} is outside the executable candidate set",
                    template.0
                )));
            }
        }
        Ok(())
    }

    fn reachable_while_avoiding(
        &self,
        root: TemplateId,
        blocked: TemplateId,
    ) -> Result<BTreeSet<TemplateId>, EngineV2Error> {
        let mut reachable = BTreeSet::new();
        let mut pending = vec![root];
        while let Some(template) = pending.pop() {
            if !reachable.insert(template) || template == blocked {
                continue;
            }
            pending.extend(self.template(template)?.referenced_templates());
        }
        Ok(reachable)
    }

    pub fn template_count(&self) -> usize {
        self.templates.len()
    }

    pub fn operation_template_count(&self) -> usize {
        self.templates
            .values()
            .filter(|template| matches!(template, NodeTemplate::Operation(_)))
            .count()
    }

    pub fn job_count(&self) -> usize {
        self.roots.len()
    }

    pub(crate) fn shares_canonical_storage_with(&self, other: &Self) -> bool {
        let shares_planning_authority = match (
            &self.planning_authority_binding,
            &other.planning_authority_binding,
        ) {
            (None, None)
            | (Some(PlanningAuthority::Disabled), Some(PlanningAuthority::Disabled)) => true,
            (
                Some(PlanningAuthority::ManifestV1(left)),
                Some(PlanningAuthority::ManifestV1(right)),
            ) => Arc::ptr_eq(left, right),
            _ => false,
        };

        self.revision == other.revision
            && self.templates.shares_storage_with(&other.templates)
            && self.roots.shares_storage_with(&other.roots)
            && self
                .acquire_eligibility
                .shares_storage_with(&other.acquire_eligibility)
            && self
                .dqc_lifecycles
                .shares_storage_with(&other.dqc_lifecycles)
            && self.qec_processes.shares_storage_with(&other.qec_processes)
            && self.qec_phases.shares_storage_with(&other.qec_phases)
            && self
                .qec_dqc_rounds
                .shares_storage_with(&other.qec_dqc_rounds)
            && shares_planning_authority
    }

    pub(crate) fn has_same_normalized_semantics(&self, other: &Self) -> bool {
        self.shares_canonical_storage_with(other)
            || self.normalized_signature() == other.normalized_signature()
    }

    pub fn normalized_signature(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.encode_signature(&mut bytes)
            .expect("Vec-backed program signatures are infallible");
        bytes
    }

    pub(crate) fn bounded_normalized_signature(
        &self,
        context: &ConstructionContext<'_>,
    ) -> Result<Arc<[u8]>, EngineV2Error> {
        context.build_signature("program signature", |sink| self.encode_signature(sink))
    }

    pub(crate) fn verify_normalized_signature(
        &self,
        signature: &[u8],
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        context.verify_signature(signature, "program signature", |sink| {
            self.encode_signature(sink)
        })
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        for (id, template) in self.templates.iter() {
            template.validate_local()?;
            if let NodeTemplate::Operation(operation) = template {
                operation
                    .scheduling
                    .eligibility
                    .validate(&operation.scheduling.demands)?;
                if let Some(trace) = &operation.scheduling.public_trace {
                    let labels_match = match &operation.scheduling.eligibility {
                        ResourceEligibility::Exact(resource) => {
                            trace.resource_labels.contains_key(resource)
                        }
                        ResourceEligibility::SameBase { candidates, .. } => candidates
                            .iter()
                            .all(|resource| trace.resource_labels.contains_key(resource)),
                        ResourceEligibility::StaticDemands => self
                            .dqc_lifecycle(*id)
                            .ok()
                            .and_then(|lifecycle| self.acquire_eligibility(lifecycle.acquire).ok())
                            .is_some_and(|eligibility| match eligibility {
                                ResourceEligibility::Exact(resource) => {
                                    trace.resource_labels.contains_key(&resource)
                                }
                                ResourceEligibility::SameBase { candidates, .. } => candidates
                                    .iter()
                                    .all(|resource| trace.resource_labels.contains_key(resource)),
                                ResourceEligibility::StaticDemands => false,
                            }),
                    };
                    if trace.source.is_empty()
                        || trace.stage_signature.is_empty()
                        || trace.resource_label.is_empty()
                        || trace.resource_labels.is_empty()
                        || trace.resource_labels.values().any(String::is_empty)
                        || trace.capacity_scale == 0
                        || trace.queue_area_ticks.is_some_and(|area| area < 0)
                        || !labels_match
                    {
                        return Err(EngineV2Error::ModelValidation(format!(
                            "operation template {} has an invalid public trace descriptor: resource={:?}, source_empty={}, signature_empty={}, label_empty={}, labels_empty={}, empty_label={}, queue_area={}, labels_match={labels_match}",
                            id.0,
                            operation.scheduling.resource,
                            trace.source.is_empty(),
                            trace.stage_signature.is_empty(),
                            trace.resource_label.is_empty(),
                            trace.resource_labels.is_empty(),
                            trace.resource_labels.values().any(String::is_empty),
                            trace.queue_area_ticks.unwrap_or_default(),
                        )));
                    }
                }
            }
            if let NodeTemplate::Acquire(acquire) = template {
                if let Some(eligibility) = self.acquire_eligibility.get(id) {
                    validate_acquire_eligibility(eligibility, acquire.ownership.device())?;
                }
            }
            if matches!(template, NodeTemplate::Retry(retry) if retry.max_attempts == 0) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "retry template {} must permit at least one attempt",
                    id.0
                )));
            }
            for referenced in template.referenced_templates() {
                if !self.templates.contains_key(&referenced) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "template {} references unknown template {}",
                        id.0, referenced.0
                    )));
                }
            }
        }
        if self
            .acquire_eligibility
            .keys()
            .any(|template| !matches!(self.templates.get(template), Some(NodeTemplate::Acquire(_))))
        {
            return Err(EngineV2Error::ModelValidation(
                "acquire eligibility references a non-acquire template".to_string(),
            ));
        }
        let mut reachable_by_job = BTreeMap::<TemplateId, BTreeSet<JobId>>::new();
        for job in self.roots.keys().copied() {
            for template in self.reachable_templates(job)? {
                reachable_by_job.entry(template).or_default().insert(job);
            }
        }
        let mut expected_qec_phases = BTreeMap::new();
        let mut expected_qec_dqc_rounds = BTreeMap::new();
        for (root, process) in self.qec_processes.iter() {
            if process.root != *root {
                return Err(EngineV2Error::ModelValidation(
                    "QEC process is indexed under the wrong root".to_string(),
                ));
            }
            process.validate(self)?;
            if expected_qec_dqc_rounds
                .insert(process.dqc_round, *root)
                .is_some()
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "QEC DQC-round template {} belongs to multiple processes",
                    process.dqc_round.0
                )));
            }
            let reachable = self.reachable_templates(process.job)?;
            if process
                .executable_templates()
                .iter()
                .any(|template| !reachable.contains(template))
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "QEC process {} is detached from job {}",
                    root.0, process.job.0
                )));
            }
            for (template, phase) in process.phase_bindings() {
                if expected_qec_phases
                    .insert(template, (*root, phase))
                    .is_some()
                {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "QEC phase template {} belongs to multiple processes",
                        template.0
                    )));
                }
            }
        }
        if self.qec_phases.deref() != &expected_qec_phases {
            return Err(EngineV2Error::ModelValidation(
                "QEC phase ownership index is not closed".to_string(),
            ));
        }
        if self.qec_dqc_rounds.deref() != &expected_qec_dqc_rounds {
            return Err(EngineV2Error::ModelValidation(
                "QEC DQC-round ownership index is not closed".to_string(),
            ));
        }
        self.validate_quality_load_shedding(&reachable_by_job)?;
        for (template, jobs) in &reachable_by_job {
            let protected = match self.template(*template)? {
                NodeTemplate::Acquire(_) | NodeTemplate::Release(_) => true,
                NodeTemplate::Operation(operation) => {
                    operation.scheduling.resource == ResourceClass::Dqc
                        && operation.scheduling.demands.is_empty()
                }
                _ => false,
            };
            if protected && !self.dqc_lifecycles.contains_key(template) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "reachable protected DQC template {} for jobs {:?} has no lifecycle",
                    template.0, jobs
                )));
            }
        }
        for (template, lifecycle) in self.dqc_lifecycles.iter() {
            let endpoints = std::iter::once(lifecycle.acquire)
                .chain(lifecycle.services.iter().copied())
                .chain(std::iter::once(lifecycle.release))
                .collect::<Vec<_>>();
            if lifecycle.services.is_empty()
                || !endpoints.contains(template)
                || endpoints
                    .iter()
                    .any(|endpoint| self.dqc_lifecycles.get(endpoint) != Some(lifecycle))
                || endpoints.iter().copied().collect::<BTreeSet<_>>().len() != endpoints.len()
            {
                return Err(EngineV2Error::ModelValidation(
                    "DQC ownership lifecycle index is not closed".to_string(),
                ));
            }
            let NodeTemplate::Acquire(acquire) = self.template(lifecycle.acquire)? else {
                return Err(EngineV2Error::ModelValidation(
                    "DQC lifecycle acquire endpoint changed".to_string(),
                ));
            };
            let NodeTemplate::Release(release) = self.template(lifecycle.release)? else {
                return Err(EngineV2Error::ModelValidation(
                    "DQC lifecycle release endpoint changed".to_string(),
                ));
            };
            if acquire.ownership != release.ownership {
                return Err(EngineV2Error::ModelValidation(
                    "DQC ownership lifecycle endpoints diverged".to_string(),
                ));
            }
            for service in &lifecycle.services {
                let NodeTemplate::Operation(operation) = self.template(*service)? else {
                    return Err(EngineV2Error::ModelValidation(
                        "DQC lifecycle service endpoint changed".to_string(),
                    ));
                };
                if operation.scheduling.resource != ResourceClass::Dqc
                    || !operation.scheduling.demands.is_empty()
                {
                    return Err(EngineV2Error::ModelValidation(
                        "DQC ownership lifecycle endpoints diverged".to_string(),
                    ));
                }
            }
            let endpoint_jobs = endpoints
                .iter()
                .map(|endpoint| reachable_by_job.get(endpoint).cloned().unwrap_or_default())
                .collect::<Vec<_>>();
            let Some(jobs) = endpoint_jobs.first() else {
                unreachable!("a lifecycle always has endpoints")
            };
            if jobs.is_empty() || endpoint_jobs.iter().any(|candidate| candidate != jobs) {
                return Err(EngineV2Error::ModelValidation(
                    "DQC ownership lifecycle is detached or crosses job reachability".to_string(),
                ));
            }
            for job in jobs {
                let root = self.root(*job)?;
                let projection = self.lifecycle_projection(root, &endpoints)?;
                if projection.as_deref().is_none_or(|projection| {
                    !is_exact_dqc_lifecycle_projection(projection, &endpoints)
                }) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "DQC ownership lifecycle has uncertain or noncanonical cardinality for job {}",
                        job.0
                    )));
                }
            }
        }
        Ok(())
    }

    fn validate_quality_load_shedding(
        &self,
        reachable_by_job: &BTreeMap<TemplateId, BTreeSet<JobId>>,
    ) -> Result<(), EngineV2Error> {
        for (conditional_id, node) in self.templates.iter() {
            let NodeTemplate::Conditional(conditional) = node else {
                continue;
            };
            let Some(BranchResolver::Adaptive {
                predicate: AdaptivePredicate::QualityLoadShedding(decision),
                ..
            }) = &conditional.resolver
            else {
                continue;
            };
            if reachable_by_job
                .get(conditional_id)
                .is_none_or(BTreeSet::is_empty)
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "quality load-shedding conditional {} is detached",
                    conditional_id.0
                )));
            }

            let execute = self.reachable_from(conditional.branches[0])?;
            let shed = self.reachable_from(conditional.branches[1])?;
            let signed = decision
                .generated_tasks
                .iter()
                .copied()
                .chain(decision.first_pending_pre_dqc_probe)
                .chain([
                    decision.send_dqc,
                    decision.dqc_controller,
                    decision.dqc_service,
                ])
                .collect::<BTreeSet<_>>();
            for root in self.roots.values().copied() {
                let outside = self.reachable_while_avoiding(root, *conditional_id)?;
                if signed.iter().any(|template| outside.contains(template)) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "quality load-shedding references escape conditional {}",
                        conditional_id.0
                    )));
                }
            }
            for (index, template) in decision.generated_tasks.iter().copied().enumerate() {
                let (name, resource) = match index {
                    0 => ("QA_CTRL_PROGRAM", ResourceClass::QaCtrl),
                    1 => ("QA", ResourceClass::Qa),
                    2 => ("QA_CTRL_READOUT", ResourceClass::QaCtrl),
                    3 => {
                        self.quality_transfer(template, "generated RECV_QA")?;
                        self.quality_shed_only(template, "generated", &execute, &shed)?;
                        continue;
                    }
                    _ => unreachable!("intrinsic validation fixes generated cardinality"),
                };
                self.quality_operation(template, "generated", name, resource, false)?;
                self.quality_shed_only(template, "generated", &execute, &shed)?;
            }

            self.quality_transfer(decision.send_dqc, "SEND_DQC")?;
            self.quality_execute_only(decision.send_dqc, "SEND_DQC", &execute, &shed)?;
            self.quality_operation(
                decision.dqc_controller,
                "DQC controller",
                "DQC_CTRL_STAGE",
                ResourceClass::DqcCtrl,
                false,
            )?;
            self.quality_execute_only(decision.dqc_controller, "DQC controller", &execute, &shed)?;
            self.quality_operation(
                decision.dqc_service,
                "DQC service",
                "DQC",
                ResourceClass::Dqc,
                true,
            )?;
            self.quality_execute_only(decision.dqc_service, "DQC service", &execute, &shed)?;

            if let Some(probe) = decision.first_pending_pre_dqc_probe {
                let Some(NodeTemplate::Operation(operation)) = self.templates.get(&probe) else {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "quality load-shedding probe reference {} is not an operation",
                        probe.0
                    )));
                };
                if !matches!(
                    operation.name.as_str(),
                    "COMPILATION_ANALYZE" | "CUT_SELECT" | "QEM_CALIBRATE"
                ) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "quality load-shedding probe reference {} has an invalid stage role",
                        probe.0
                    )));
                }
                self.quality_execute_only(probe, "probe", &execute, &shed)?;
            }

            let generated = decision.generated_tasks.clone();
            if self.lifecycle_projection(conditional.branches[0], &generated)? != Some(Vec::new())
                || self.lifecycle_projection(conditional.branches[1], &generated)?
                    != Some(generated.clone())
            {
                return Err(EngineV2Error::ModelValidation(
                    "quality load-shedding generated references have invalid branch order or cardinality"
                        .to_string(),
                ));
            }
            let mut execute_order = decision
                .first_pending_pre_dqc_probe
                .into_iter()
                .collect::<Vec<_>>();
            execute_order.extend([
                decision.send_dqc,
                decision.dqc_controller,
                decision.dqc_service,
            ]);
            if self.lifecycle_projection(conditional.branches[0], &execute_order)?
                != Some(execute_order.clone())
                || self.lifecycle_projection(conditional.branches[1], &execute_order)?
                    != Some(Vec::new())
            {
                return Err(EngineV2Error::ModelValidation(
                    "quality load-shedding execute references have invalid branch order or cardinality"
                        .to_string(),
                ));
            }
        }
        Ok(())
    }

    fn quality_operation(
        &self,
        template: TemplateId,
        label: &str,
        name: &str,
        resource: ResourceClass,
        protected: bool,
    ) -> Result<(), EngineV2Error> {
        let Some(NodeTemplate::Operation(operation)) = self.templates.get(&template) else {
            return Err(EngineV2Error::ModelValidation(format!(
                "quality load-shedding {label} reference {} is not an operation",
                template.0
            )));
        };
        if operation.name != name
            || operation.scheduling.resource != resource
            || (protected && !operation.scheduling.demands.is_empty())
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "quality load-shedding {label} reference {} has the wrong operation role",
                template.0
            )));
        }
        Ok(())
    }

    fn quality_transfer(&self, template: TemplateId, label: &str) -> Result<(), EngineV2Error> {
        if !matches!(
            self.templates.get(&template),
            Some(NodeTemplate::Transfer(_))
        ) {
            return Err(EngineV2Error::ModelValidation(format!(
                "quality load-shedding {label} reference {} is not a transfer",
                template.0
            )));
        }
        Ok(())
    }

    fn quality_execute_only(
        &self,
        template: TemplateId,
        label: &str,
        execute: &BTreeSet<TemplateId>,
        shed: &BTreeSet<TemplateId>,
    ) -> Result<(), EngineV2Error> {
        if !execute.contains(&template) || shed.contains(&template) {
            return Err(EngineV2Error::ModelValidation(format!(
                "quality load-shedding {label} reference {} must be execute-branch only",
                template.0
            )));
        }
        Ok(())
    }

    fn quality_shed_only(
        &self,
        template: TemplateId,
        label: &str,
        execute: &BTreeSet<TemplateId>,
        shed: &BTreeSet<TemplateId>,
    ) -> Result<(), EngineV2Error> {
        if !shed.contains(&template) || execute.contains(&template) {
            return Err(EngineV2Error::ModelValidation(format!(
                "quality load-shedding {label} reference {} must be shed-branch only",
                template.0
            )));
        }
        Ok(())
    }

    fn lifecycle_projection(
        &self,
        root: TemplateId,
        endpoints: &[TemplateId],
    ) -> Result<Option<Vec<TemplateId>>, EngineV2Error> {
        fn concatenate(
            left: Vec<TemplateId>,
            right: Vec<TemplateId>,
            limit: usize,
        ) -> Option<Vec<TemplateId>> {
            if left.len().checked_add(right.len())? > limit {
                return None;
            }
            let mut combined = left;
            combined.extend(right);
            Some(combined)
        }

        fn project(
            program: &Program,
            root: TemplateId,
            endpoints: &BTreeSet<TemplateId>,
            lifecycle: &[TemplateId],
            limit: usize,
            memo: &mut BTreeMap<TemplateId, Option<Vec<TemplateId>>>,
            visiting: &mut BTreeSet<TemplateId>,
        ) -> Result<Option<Vec<TemplateId>>, EngineV2Error> {
            if let Some(projection) = memo.get(&root) {
                return Ok(projection.clone());
            }
            if !visiting.insert(root) {
                return Err(EngineV2Error::ModelValidation(
                    "program control structure contains a cycle".to_string(),
                ));
            }
            let leaf = || endpoints.contains(&root).then(|| vec![root]);
            let projection = match program.template(root)? {
                NodeTemplate::Operation(_)
                | NodeTemplate::Join(_)
                | NodeTemplate::Barrier(_)
                | NodeTemplate::Transfer(_)
                | NodeTemplate::Acquire(_)
                | NodeTemplate::Release(_) => Some(leaf().unwrap_or_default()),
                NodeTemplate::Sequence(sequence) => {
                    let mut combined = Vec::new();
                    for child in &sequence.children {
                        let Some(child) =
                            project(program, *child, endpoints, lifecycle, limit, memo, visiting)?
                        else {
                            visiting.remove(&root);
                            memo.insert(root, None);
                            return Ok(None);
                        };
                        let Some(next) = concatenate(combined, child, limit) else {
                            visiting.remove(&root);
                            memo.insert(root, None);
                            return Ok(None);
                        };
                        combined = next;
                    }
                    Some(combined)
                }
                NodeTemplate::Loop(template) => {
                    let body = project(
                        program,
                        template.body,
                        endpoints,
                        lifecycle,
                        limit,
                        memo,
                        visiting,
                    )?;
                    match (template.bound, body) {
                        (_, Some(body)) if body.is_empty() => Some(Vec::new()),
                        (LoopBound::Count(0), _) => Some(Vec::new()),
                        (LoopBound::Count(iterations), Some(body))
                            if iterations > 0
                                && is_exact_lifecycle_repetition(&body, lifecycle) =>
                        {
                            Some(lifecycle.to_vec())
                        }
                        (LoopBound::Count(iterations), Some(body))
                            if iterations > 0
                                && lifecycle.len() >= 3
                                && is_exact_lifecycle_repetition(
                                    &body,
                                    &lifecycle[1..lifecycle.len() - 1],
                                ) =>
                        {
                            Some(lifecycle[1..lifecycle.len() - 1].to_vec())
                        }
                        (LoopBound::Count(iterations), Some(body)) => {
                            let count = usize::try_from(iterations).ok();
                            let total = count.and_then(|count| body.len().checked_mul(count));
                            if total.is_none_or(|total| total > limit) {
                                None
                            } else {
                                Some(body.repeat(count.expect("bounded loop count fits usize")))
                            }
                        }
                        (LoopBound::Runtime, _) | (_, None) => None,
                    }
                }
                NodeTemplate::Conditional(template) => {
                    let quality_decision = match &template.resolver {
                        Some(BranchResolver::Adaptive {
                            predicate: AdaptivePredicate::QualityLoadShedding(decision),
                            ..
                        }) if endpoints.contains(&decision.dqc_service) => Some(decision),
                        _ => None,
                    };
                    if let Some(decision) = quality_decision {
                        let execute = project(
                            program,
                            template.branches[0],
                            endpoints,
                            lifecycle,
                            limit,
                            memo,
                            visiting,
                        )?;
                        let shed = project(
                            program,
                            template.branches[1],
                            endpoints,
                            lifecycle,
                            limit,
                            memo,
                            visiting,
                        )?;
                        let lifecycle = program.dqc_lifecycle(decision.dqc_service)?;
                        let expected = std::iter::once(lifecycle.acquire)
                            .chain(lifecycle.services.iter().copied())
                            .chain(std::iter::once(lifecycle.release))
                            .collect::<Vec<_>>();
                        match (execute, shed) {
                            (Some(execute), Some(shed))
                                if is_exact_lifecycle_repetition(&execute, &expected)
                                    && shed.is_empty() =>
                            {
                                Some(execute)
                            }
                            _ => None,
                        }
                    } else {
                        let mut common = None;
                        for branch in &template.branches {
                            let branch = project(
                                program, *branch, endpoints, lifecycle, limit, memo, visiting,
                            )?;
                            match &common {
                                None => common = Some(branch),
                                Some(expected) if expected == &branch => {}
                                Some(_) => return Ok(None),
                            }
                        }
                        common.unwrap_or(Some(Vec::new()))
                    }
                }
                NodeTemplate::Retry(template) => {
                    let body = project(
                        program,
                        template.body,
                        endpoints,
                        lifecycle,
                        limit,
                        memo,
                        visiting,
                    )?;
                    match (template.max_attempts, body) {
                        (_, Some(body)) if body.is_empty() => Some(Vec::new()),
                        (1, body) => body,
                        _ => None,
                    }
                }
                NodeTemplate::Fork(template) => {
                    let mut nonempty = None;
                    for child in &template.children {
                        let child =
                            project(program, *child, endpoints, lifecycle, limit, memo, visiting)?;
                        match child {
                            Some(child) if child.is_empty() => {}
                            Some(child) if nonempty.is_none() => nonempty = Some(child),
                            _ => return Ok(None),
                        }
                    }
                    let join = project(
                        program,
                        template.join,
                        endpoints,
                        lifecycle,
                        limit,
                        memo,
                        visiting,
                    )?;
                    match (nonempty, join) {
                        (None, Some(join)) => Some(join),
                        (Some(children), Some(join)) => concatenate(children, join, limit),
                        _ => None,
                    }
                }
                NodeTemplate::Spawn(template) => {
                    let child = project(
                        program,
                        template.child,
                        endpoints,
                        lifecycle,
                        limit,
                        memo,
                        visiting,
                    )?;
                    let count = match (&template.spec, template.count) {
                        (Some(SpawnSpec::CuttingFragments { count, .. }), None) => Some(*count),
                        (None, count) => count,
                        (Some(_), Some(_)) => None,
                    };
                    match (count, child) {
                        (_, Some(child)) if child.is_empty() => Some(Vec::new()),
                        (Some(0), _) => Some(Vec::new()),
                        (Some(count), Some(child))
                            if count > 0 && is_exact_lifecycle_repetition(&child, lifecycle) =>
                        {
                            Some(lifecycle.to_vec())
                        }
                        (Some(count), Some(child))
                            if count > 0
                                && lifecycle.len() >= 3
                                && is_exact_lifecycle_repetition(
                                    &child,
                                    &lifecycle[1..lifecycle.len() - 1],
                                ) =>
                        {
                            Some(lifecycle[1..lifecycle.len() - 1].to_vec())
                        }
                        (Some(count), Some(child)) => {
                            let count = usize::try_from(count).ok();
                            let total = count.and_then(|count| child.len().checked_mul(count));
                            if total.is_none_or(|total| total > limit) {
                                None
                            } else {
                                Some(child.repeat(count.expect("bounded spawn count fits usize")))
                            }
                        }
                        _ => None,
                    }
                }
                NodeTemplate::Window(template) => project(
                    program,
                    template.body,
                    endpoints,
                    lifecycle,
                    limit,
                    memo,
                    visiting,
                )?,
            };
            visiting.remove(&root);
            memo.insert(root, projection.clone());
            Ok(projection)
        }

        let endpoint_set = endpoints.iter().copied().collect::<BTreeSet<_>>();
        project(
            self,
            root,
            &endpoint_set,
            endpoints,
            endpoints.len(),
            &mut BTreeMap::new(),
            &mut BTreeSet::new(),
        )
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed program signatures are infallible");
    }

    fn encode_signature(&self, sink: &mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"PRG9")?;
        sink.write_len(self.templates.len(), "program template count")?;
        for (id, template) in self.templates.iter() {
            sink.write_u32(id.0)?;
            template.encode_signature(sink)?;
        }
        sink.write_len(self.roots.len(), "program root count")?;
        for (job, root) in self.roots.iter() {
            sink.write_i64(job.0)?;
            sink.write_u32(root.0)?;
        }
        sink.write_len(
            self.acquire_eligibility.len(),
            "program acquire-eligibility count",
        )?;
        for (template, eligibility) in self.acquire_eligibility.iter() {
            sink.write_u32(template.0)?;
            eligibility.encode_signature(sink)?;
        }
        sink.write_len(self.dqc_lifecycles.len(), "program DQC lifecycle count")?;
        for (template, lifecycle) in self.dqc_lifecycles.iter() {
            sink.write_u32(template.0)?;
            sink.write_u32(lifecycle.acquire.0)?;
            encode_template_ids(sink, &lifecycle.services)?;
            sink.write_u32(lifecycle.release.0)?;
        }
        sink.write_len(self.qec_processes.len(), "program QEC process count")?;
        for (root, process) in self.qec_processes.iter() {
            sink.write_u32(root.0)?;
            process.encode_signature(sink)?;
        }
        if let Some(binding) = &self.planning_authority_binding {
            sink.write_bytes(b"PLB1")?;
            binding.encode_signature(sink)?;
        }
        Ok(())
    }
}
