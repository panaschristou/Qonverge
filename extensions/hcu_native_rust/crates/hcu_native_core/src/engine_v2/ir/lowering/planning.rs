#[cfg(test)]
use std::cell::Cell;

use super::{
    planning_source_authority, Arc, BTreeMap, BTreeSet, CanonicalSignatureSink, EngineV2Error,
    JobId, NativeRuntimeConfig, ProfileCatalog, Program, SourceCatalog, SourceF64,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlanningRule {
    Spt,
    Lpt,
    Fifo,
}

impl PlanningRule {
    pub(super) fn parse(source: &str) -> Result<Self, EngineV2Error> {
        match source.trim().to_ascii_lowercase().as_str() {
            "spt" => Ok(Self::Spt),
            "lpt" => Ok(Self::Lpt),
            "fifo" => Ok(Self::Fifo),
            _ => Err(EngineV2Error::ModelValidation(format!(
                "unsupported planning rule {source}"
            ))),
        }
    }

    pub(super) fn tag(self) -> u8 {
        match self {
            Self::Spt => 0,
            Self::Lpt => 1,
            Self::Fifo => 2,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanningCaps {
    pub max_tasks: u64,
    pub max_total_exec: u64,
    pub max_batch_pred_time_s: SourceF64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanningJobFact {
    pub job: JobId,
    pub num_circuits: u64,
    pub shots: u64,
    pub circuit_len_us: SourceF64,
    pub per_circuit_overhead_us: SourceF64,
    pub per_shot_overhead_us: SourceF64,
    pub execution_count: u64,
    pub predicted_work_s: SourceF64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanningManifest {
    pub(super) schema_version: u32,
    pub(super) source_job_ids: Vec<JobId>,
    pub(super) job_facts: Vec<PlanningJobFact>,
    pub(super) batches: Vec<Vec<JobId>>,
    pub(super) batch_order: Vec<u32>,
    pub(super) ranks: BTreeMap<JobId, u64>,
    pub(super) rule: PlanningRule,
    pub(super) caps: PlanningCaps,
    pub(super) subjob_overhead_s: SourceF64,
    pub(super) rep_delay_us: SourceF64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PlanningSourceAuthority {
    pub(super) source_job_ids: Vec<JobId>,
    pub(super) job_facts: Vec<PlanningJobFact>,
    pub(super) rule: PlanningRule,
    pub(super) caps: PlanningCaps,
    pub(super) subjob_overhead_s: SourceF64,
    pub(super) rep_delay_us: SourceF64,
}

impl PlanningManifest {
    pub(super) fn validate_intrinsic(&self) -> Result<(), EngineV2Error> {
        if self.schema_version != 1 {
            return Err(EngineV2Error::ModelValidation(format!(
                "unsupported planning manifest schema {}",
                self.schema_version
            )));
        }
        if self.caps.max_tasks == 0 || self.caps.max_total_exec == 0 {
            return Err(EngineV2Error::ModelValidation(
                "planning caps must be strictly positive".to_string(),
            ));
        }
        if self.caps.max_batch_pred_time_s.to_f64() <= 0.0 {
            return Err(EngineV2Error::ModelValidation(
                "planning predicted-time cap must be strictly positive".to_string(),
            ));
        }
        if self
            .source_job_ids
            .windows(2)
            .any(|pair| pair[0] >= pair[1])
        {
            return Err(EngineV2Error::ModelValidation(
                "planning source jobs are not in strict canonical order".to_string(),
            ));
        }
        if self.job_facts.len() != self.source_job_ids.len()
            || self
                .job_facts
                .iter()
                .map(|fact| fact.job)
                .ne(self.source_job_ids.iter().copied())
        {
            return Err(EngineV2Error::ModelValidation(
                "planning facts do not cover the canonical source jobs".to_string(),
            ));
        }
        for fact in &self.job_facts {
            let execution_count = fact
                .num_circuits
                .checked_mul(fact.shots)
                .ok_or(EngineV2Error::IdentityOverflow("planning execution count"))?;
            if execution_count != fact.execution_count {
                return Err(EngineV2Error::ModelValidation(format!(
                    "planning execution count for job {} is forged",
                    fact.job.0
                )));
            }
            let per_exec_s = (self.rep_delay_us.to_f64()
                + fact.circuit_len_us.to_f64()
                + fact.per_shot_overhead_us.to_f64())
                * 1.0e-6;
            let predicted_work_s = execution_count as f64 * per_exec_s
                + fact.num_circuits as f64 * (fact.per_circuit_overhead_us.to_f64() * 1.0e-6);
            if predicted_work_s.to_bits() != fact.predicted_work_s.to_f64().to_bits() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "planning predicted work for job {} is forged",
                    fact.job.0
                )));
            }
        }
        if self.batches.iter().any(Vec::is_empty) {
            return Err(EngineV2Error::ModelValidation(
                "planning manifest contains an empty batch".to_string(),
            ));
        }
        let mut batched_jobs = BTreeSet::new();
        let mut batched_count = 0_usize;
        for batch in &self.batches {
            for job in batch {
                batched_count = batched_count
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("planning batch job count"))?;
                if !batched_jobs.insert(*job) {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "planning batch membership repeats job {}",
                        job.0
                    )));
                }
            }
        }
        if batched_count != self.source_job_ids.len()
            || batched_jobs
                .iter()
                .copied()
                .ne(self.source_job_ids.iter().copied())
        {
            return Err(EngineV2Error::ModelValidation(
                "planning batches do not cover exactly the source jobs".to_string(),
            ));
        }
        if self.batch_order.len() != self.batches.len() {
            return Err(EngineV2Error::ModelValidation(
                "planning batch order has the wrong cardinality".to_string(),
            ));
        }
        let mut ordered_batches = self.batch_order.clone();
        ordered_batches.sort_unstable();
        let expected_batches = (0..self.batches.len())
            .map(|index| {
                u32::try_from(index)
                    .map_err(|_| EngineV2Error::IdentityOverflow("planning batch index"))
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;
        if ordered_batches != expected_batches {
            return Err(EngineV2Error::ModelValidation(
                "planning batch order is not a permutation".to_string(),
            ));
        }
        if self.ranks != planning_ranks(&self.batches, &self.batch_order)? {
            return Err(EngineV2Error::ModelValidation(
                "planning materialization ranks are not canonical".to_string(),
            ));
        }
        Ok(())
    }

    pub(super) fn validate_source_authority(
        &self,
        source: &PlanningSourceAuthority,
    ) -> Result<(), EngineV2Error> {
        if self.source_job_ids != source.source_job_ids
            || self.job_facts != source.job_facts
            || self.rule != source.rule
            || self.caps != source.caps
            || self.subjob_overhead_s != source.subjob_overhead_s
            || self.rep_delay_us != source.rep_delay_us
        {
            return Err(EngineV2Error::ModelValidation(
                "planning authority disagrees with canonical runtime source".to_string(),
            ));
        }
        Ok(())
    }

    pub(super) fn rank(&self, job: JobId) -> Option<u64> {
        self.ranks.get(&job).copied()
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u32(self.schema_version)?;
        encode_signature_len(sink, self.source_job_ids.len())?;
        for job in &self.source_job_ids {
            sink.write_i64(job.0)?;
        }
        encode_signature_len(sink, self.job_facts.len())?;
        for fact in &self.job_facts {
            sink.write_i64(fact.job.0)?;
            sink.write_u64(fact.num_circuits)?;
            sink.write_u64(fact.shots)?;
            fact.circuit_len_us.encode_signature(sink)?;
            fact.per_circuit_overhead_us.encode_signature(sink)?;
            fact.per_shot_overhead_us.encode_signature(sink)?;
            sink.write_u64(fact.execution_count)?;
            fact.predicted_work_s.encode_signature(sink)?;
        }
        encode_signature_len(sink, self.batches.len())?;
        for batch in &self.batches {
            encode_signature_len(sink, batch.len())?;
            for job in batch {
                sink.write_i64(job.0)?;
            }
        }
        encode_signature_len(sink, self.batch_order.len())?;
        for batch in &self.batch_order {
            sink.write_u32(*batch)?;
        }
        sink.write_u8(self.rule.tag())?;
        sink.write_u64(self.caps.max_tasks)?;
        sink.write_u64(self.caps.max_total_exec)?;
        self.caps.max_batch_pred_time_s.encode_signature(sink)?;
        self.subjob_overhead_s.encode_signature(sink)?;
        self.rep_delay_us.encode_signature(sink)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum PlanningAuthority {
    #[default]
    Disabled,
    ManifestV1(Arc<PlanningManifest>),
}

#[cfg(test)]
thread_local! {
    static PLANNING_DERIVATION_COUNTS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

impl PlanningAuthority {
    pub fn is_enabled(&self) -> bool {
        matches!(self, Self::ManifestV1(_))
    }

    pub fn batches(&self) -> &[Vec<JobId>] {
        match self {
            Self::Disabled => &[],
            Self::ManifestV1(manifest) => &manifest.batches,
        }
    }

    pub fn batch_order(&self) -> &[u32] {
        match self {
            Self::Disabled => &[],
            Self::ManifestV1(manifest) => &manifest.batch_order,
        }
    }

    pub(super) fn rank(&self, job: JobId) -> Option<u64> {
        match self {
            Self::Disabled => None,
            Self::ManifestV1(manifest) => manifest.rank(job),
        }
    }

    pub(super) fn validate_program_binding(&self, program: &Program) -> Result<(), EngineV2Error> {
        match program.planning_authority_binding() {
            Some(Self::ManifestV1(binding)) if matches!(self, Self::ManifestV1(authority) if Arc::ptr_eq(binding, authority)) => {
                Ok(())
            }
            Some(binding) if binding == self => Ok(()),
            Some(_) => Err(EngineV2Error::ModelValidation(
                "program planning authority binding does not match scheduler authority".to_string(),
            )),
            None if !self.is_enabled() => Ok(()),
            None => Err(EngineV2Error::ModelValidation(
                "planned program is missing its planning authority binding".to_string(),
            )),
        }
    }

    pub(crate) fn validate_materialization(
        &self,
        job: JobId,
        program: &Program,
    ) -> Result<(), EngineV2Error> {
        program.root(job)?;
        self.validate_program_binding(program)?;
        if let Self::ManifestV1(manifest) = self {
            if manifest.source_job_ids.binary_search(&job).is_ok() && manifest.rank(job).is_none() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "planned job {} has no materialization rank",
                    job.0
                )));
            }
        }
        Ok(())
    }

    pub(super) fn validate(
        &self,
        program: &Program,
        source_catalog: &SourceCatalog,
        profile_catalog: &ProfileCatalog,
    ) -> Result<(), EngineV2Error> {
        self.validate_program_binding(program)?;
        let runtime: NativeRuntimeConfig = serde_json::from_value(profile_catalog.runtime.clone())
            .map_err(|error| {
                EngineV2Error::ModelValidation(format!(
                    "planning authority cannot reconstruct runtime source: {error}"
                ))
            })?;
        if runtime.planning.manifest.is_some() {
            return Err(EngineV2Error::ModelValidation(
                "canonical planning runtime must not retain a transport manifest".to_string(),
            ));
        }
        match self {
            Self::Disabled if !runtime.planning.enabled => Ok(()),
            Self::ManifestV1(manifest) if runtime.planning.enabled => {
                let source = planning_source_authority(
                    &runtime,
                    &profile_catalog.config_metadata,
                    source_catalog,
                )?;
                manifest.validate_intrinsic()?;
                manifest.validate_source_authority(&source)
            }
            _ => Err(EngineV2Error::ModelValidation(
                "planning authority disagrees with canonical runtime source".to_string(),
            )),
        }
    }

    #[cfg(test)]
    pub(crate) fn testing_manifest(job: JobId) -> Self {
        let zero = SourceF64::nonnegative(0.0, "test planning zero").unwrap();
        let manifest = PlanningManifest {
            schema_version: 1,
            source_job_ids: vec![job],
            job_facts: vec![PlanningJobFact {
                job,
                num_circuits: 1,
                shots: 1,
                circuit_len_us: zero,
                per_circuit_overhead_us: zero,
                per_shot_overhead_us: zero,
                execution_count: 1,
                predicted_work_s: zero,
            }],
            batches: vec![vec![job]],
            batch_order: vec![0],
            ranks: BTreeMap::from([(job, 0)]),
            rule: PlanningRule::Fifo,
            caps: PlanningCaps {
                max_tasks: 1,
                max_total_exec: 1,
                max_batch_pred_time_s: SourceF64::positive(1.0, "test planning cap").unwrap(),
            },
            subjob_overhead_s: zero,
            rep_delay_us: zero,
        };
        manifest.validate_intrinsic().unwrap();
        Self::ManifestV1(Arc::new(manifest))
    }

    #[cfg(test)]
    pub(crate) fn testing_reset_derivation_counts() {
        PLANNING_DERIVATION_COUNTS.with(|counts| counts.set((0, 0)));
    }

    #[cfg(test)]
    pub(crate) fn testing_derivation_counts() -> (u64, u64) {
        PLANNING_DERIVATION_COUNTS.with(Cell::get)
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed planning-authority signatures are infallible");
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"PLN1")?;
        match self {
            Self::Disabled => sink.write_u8(0)?,
            Self::ManifestV1(manifest) => {
                sink.write_u8(1)?;
                manifest.encode_signature(sink)?;
            }
        }
        Ok(())
    }
}

fn encode_signature_len(
    sink: &mut dyn CanonicalSignatureSink,
    value: usize,
) -> Result<(), EngineV2Error> {
    sink.write_len(value, "signature length")
}

pub(super) fn planning_ranks(
    batches: &[Vec<JobId>],
    batch_order: &[u32],
) -> Result<BTreeMap<JobId, u64>, EngineV2Error> {
    let mut ranks = BTreeMap::new();
    let mut rank = 0_u64;
    for batch_index in batch_order {
        let index = usize::try_from(*batch_index)
            .map_err(|_| EngineV2Error::IdentityOverflow("planning batch index"))?;
        let batch = batches.get(index).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!(
                "planning batch order names unknown batch {batch_index}"
            ))
        })?;
        for job in batch {
            if ranks.insert(*job, rank).is_some() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "planning materialization order repeats job {}",
                    job.0
                )));
            }
            rank = rank.checked_add(1).ok_or(EngineV2Error::IdentityOverflow(
                "planning materialization rank",
            ))?;
        }
    }
    Ok(ranks)
}

pub(super) fn plan_batches_ffd(
    facts: &[PlanningJobFact],
    caps: &PlanningCaps,
    subjob_overhead_s: SourceF64,
) -> Result<Vec<Vec<JobId>>, EngineV2Error> {
    #[cfg(test)]
    PLANNING_DERIVATION_COUNTS.with(|counts| {
        let (ffd, order) = counts.get();
        counts.set((ffd.saturating_add(1), order));
    });
    let mut ordered = facts.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| {
        right
            .predicted_work_s
            .to_f64()
            .total_cmp(&left.predicted_work_s.to_f64())
            .then_with(|| right.execution_count.cmp(&left.execution_count))
            .then_with(|| left.job.cmp(&right.job))
    });
    let mut batches = Vec::<Vec<JobId>>::new();
    let mut batch_exec = Vec::<u64>::new();
    let mut batch_work = Vec::<f64>::new();
    for fact in ordered {
        let mut placed = false;
        for index in 0..batches.len() {
            let task_count = u64::try_from(batches[index].len())
                .map_err(|_| EngineV2Error::IdentityOverflow("planning batch task count"))?;
            let next_tasks = task_count
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("planning batch task count"))?;
            let next_exec = batch_exec[index].checked_add(fact.execution_count).ok_or(
                EngineV2Error::IdentityOverflow("planning batch execution count"),
            )?;
            if next_tasks > caps.max_tasks || next_exec > caps.max_total_exec {
                continue;
            }
            let predicted =
                subjob_overhead_s.to_f64() + batch_work[index] + fact.predicted_work_s.to_f64();
            if predicted > caps.max_batch_pred_time_s.to_f64() {
                continue;
            }
            batches[index].push(fact.job);
            batch_exec[index] = next_exec;
            batch_work[index] += fact.predicted_work_s.to_f64();
            placed = true;
            break;
        }
        if !placed {
            batches.push(vec![fact.job]);
            batch_exec.push(fact.execution_count);
            batch_work.push(fact.predicted_work_s.to_f64());
        }
    }
    Ok(batches)
}

pub(super) fn order_planning_batches(
    facts: &[PlanningJobFact],
    batches: &[Vec<JobId>],
    rule: PlanningRule,
    subjob_overhead_s: SourceF64,
) -> Result<Vec<u32>, EngineV2Error> {
    #[cfg(test)]
    PLANNING_DERIVATION_COUNTS.with(|counts| {
        let (ffd, order) = counts.get();
        counts.set((ffd, order.saturating_add(1)));
    });
    let by_job = facts
        .iter()
        .map(|fact| (fact.job, fact.predicted_work_s.to_f64()))
        .collect::<BTreeMap<_, _>>();
    let mut scored = batches
        .iter()
        .enumerate()
        .map(|(index, batch)| {
            let mut score = subjob_overhead_s.to_f64();
            for job in batch {
                score += by_job.get(job).copied().ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "planning batch names unknown job {}",
                        job.0
                    ))
                })?;
            }
            Ok((
                u32::try_from(index)
                    .map_err(|_| EngineV2Error::IdentityOverflow("planning batch index"))?,
                score,
                batch.as_slice(),
            ))
        })
        .collect::<Result<Vec<_>, EngineV2Error>>()?;
    match rule {
        PlanningRule::Fifo => {}
        PlanningRule::Spt => scored.sort_by(|left, right| {
            left.1
                .total_cmp(&right.1)
                .then_with(|| left.2.cmp(right.2))
                .then_with(|| left.0.cmp(&right.0))
        }),
        PlanningRule::Lpt => scored.sort_by(|left, right| {
            right
                .1
                .total_cmp(&left.1)
                .then_with(|| left.2.cmp(right.2))
                .then_with(|| left.0.cmp(&right.0))
        }),
    }
    Ok(scored.into_iter().map(|(index, _, _)| index).collect())
}
