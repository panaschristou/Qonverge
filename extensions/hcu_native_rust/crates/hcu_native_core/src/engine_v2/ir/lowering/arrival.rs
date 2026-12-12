use super::{
    append_usize, arrival_authority_from_source, ArrivalDrawKindV1, ArrivalRandomKeyV1,
    CanonicalSignatureSink, EngineV2Error, JobId, NativeRuntimeConfig, ProfileCatalog,
    RandomAlgorithm, RandomOracle, SourceCatalog, Tick,
};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SourceF64(pub(super) u64);

impl SourceF64 {
    pub fn nonnegative(value: f64, field: &str) -> Result<Self, EngineV2Error> {
        if !value.is_finite() || value < 0.0 {
            return Err(EngineV2Error::ModelValidation(format!(
                "{field} must be finite and nonnegative"
            )));
        }
        Ok(Self(value.to_bits()))
    }

    pub fn positive(value: f64, field: &str) -> Result<Self, EngineV2Error> {
        let value = Self::nonnegative(value, field)?;
        if value.to_f64() == 0.0 {
            return Err(EngineV2Error::ModelValidation(format!(
                "{field} must be positive"
            )));
        }
        Ok(value)
    }

    pub fn to_f64(self) -> f64 {
        f64::from_bits(self.0)
    }

    pub(super) fn append_signature(self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed source-f64 signatures are infallible");
    }

    pub(crate) fn encode_signature(
        self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u64(self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum DqcAllocationProfile {
    MonolithicExclusive,
    MonolithicCohort,
    MonolithicMultiprogramming,
    PartitionedExclusive,
}

impl DqcAllocationProfile {
    pub(super) fn parse(raw: &str) -> Result<Self, EngineV2Error> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "exclusive" | "monolithic" | "monolithic_exclusive" => Ok(Self::MonolithicExclusive),
            "cohort" | "gang" | "batch_cohort" | "monolithic_cohort" => Ok(Self::MonolithicCohort),
            "multiprogrammed" | "multiprogramming" | "monolithic_multiprogramming" => {
                Ok(Self::MonolithicMultiprogramming)
            }
            "partitioned" | "partitioned_exclusive" => Ok(Self::PartitionedExclusive),
            _ => Err(EngineV2Error::ModelValidation(format!(
                "unsupported DQC allocation mode {raw}"
            ))),
        }
    }

    pub(super) fn tag(self) -> u8 {
        match self {
            Self::MonolithicExclusive => 0,
            Self::MonolithicCohort => 1,
            Self::MonolithicMultiprogramming => 2,
            Self::PartitionedExclusive => 3,
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct JobArrival {
    pub at: Tick,
    pub job: JobId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoissonArrivalParamsV1 {
    pub rate_per_s: SourceF64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Mmpp2ArrivalParamsV1 {
    pub lambda0_per_s: SourceF64,
    pub lambda1_per_s: SourceF64,
    pub q01_per_s: SourceF64,
    pub q10_per_s: SourceF64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ArrivalProcessV1 {
    Poisson(PoissonArrivalParamsV1),
    Mmpp2(Mmpp2ArrivalParamsV1),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedArrivalProcessV1 {
    pub seed_authority: u64,
    pub stream: u64,
    pub job_count_bound: u64,
    pub horizon: Tick,
    pub process: ArrivalProcessV1,
}

impl KeyedArrivalProcessV1 {
    pub(super) fn generate(&self, jobs: &[JobId]) -> Result<Vec<JobArrival>, EngineV2Error> {
        if self.horizon == Tick::ZERO {
            return Err(EngineV2Error::ModelValidation(
                "keyed arrival horizon must be positive".to_string(),
            ));
        }
        let job_count = u64::try_from(jobs.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("arrival job count"))?;
        if job_count > self.job_count_bound {
            return Err(EngineV2Error::ModelValidation(format!(
                "arrival job count {job_count} exceeds authority bound {}",
                self.job_count_bound
            )));
        }

        match &self.process {
            ArrivalProcessV1::Poisson(params) => self.generate_poisson(jobs, params),
            ArrivalProcessV1::Mmpp2(params) => self.generate_mmpp2(jobs, params),
        }
    }

    fn generate_poisson(
        &self,
        jobs: &[JobId],
        params: &PoissonArrivalParamsV1,
    ) -> Result<Vec<JobArrival>, EngineV2Error> {
        let rate = params.rate_per_s.to_f64();
        if !rate.is_finite() || rate <= 0.0 {
            return Err(EngineV2Error::InvalidRate(
                "Poisson arrival rate must be finite and positive".to_string(),
            ));
        }
        let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, self.seed_authority);
        let mut at_s = 0.0_f64;
        let mut arrivals = Vec::with_capacity(jobs.len());
        for (ordinal, job) in jobs.iter().copied().enumerate() {
            let draw = u64::try_from(ordinal)
                .map_err(|_| EngineV2Error::IdentityOverflow("Poisson arrival draw"))?;
            let unit = oracle.draw_arrival_unit53_v1(ArrivalRandomKeyV1::new(
                self.stream,
                0,
                ArrivalDrawKindV1::Interarrival,
                draw,
            ));
            let delay_s = -unit.ln() / rate;
            at_s += delay_s;
            let at = Tick::from_seconds(at_s)?;
            if at >= self.horizon {
                return Err(EngineV2Error::ModelValidation(format!(
                    "Poisson authority exhausted its horizon before job {}",
                    job.0
                )));
            }
            arrivals.push(JobArrival { at, job });
        }
        Ok(arrivals)
    }

    fn generate_mmpp2(
        &self,
        jobs: &[JobId],
        params: &Mmpp2ArrivalParamsV1,
    ) -> Result<Vec<JobArrival>, EngineV2Error> {
        let lambdas = [params.lambda0_per_s.to_f64(), params.lambda1_per_s.to_f64()];
        let switches = [params.q01_per_s.to_f64(), params.q10_per_s.to_f64()];
        if lambdas.iter().any(|rate| !rate.is_finite() || *rate < 0.0) {
            return Err(EngineV2Error::InvalidRate(
                "MMPP arrival rates must be finite and nonnegative".to_string(),
            ));
        }
        if switches
            .iter()
            .any(|rate| !rate.is_finite() || *rate <= 0.0)
        {
            return Err(EngineV2Error::InvalidRate(
                "MMPP state-switch rates must be finite and positive".to_string(),
            ));
        }

        let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, self.seed_authority);
        let horizon_s = self.horizon.to_seconds();
        let mut arrivals = Vec::with_capacity(jobs.len());
        let mut state = 0_usize;
        let mut epoch = 0_u64;
        let mut segment_start_s = 0.0_f64;

        while arrivals.len() < jobs.len() {
            let switch_unit = oracle.draw_arrival_unit53_v1(ArrivalRandomKeyV1::new(
                self.stream,
                epoch,
                ArrivalDrawKindV1::StateSwitch,
                0,
            ));
            let switch_at_s = segment_start_s - switch_unit.ln() / switches[state];
            if switch_at_s <= segment_start_s {
                return Err(EngineV2Error::ModelValidation(
                    "MMPP state clock made no representable progress".to_string(),
                ));
            }
            let segment_end_s = switch_at_s.min(horizon_s);

            if lambdas[state] > 0.0 {
                let mut candidate_s = segment_start_s;
                let mut draw = 0_u64;
                loop {
                    let unit = oracle.draw_arrival_unit53_v1(ArrivalRandomKeyV1::new(
                        self.stream,
                        epoch,
                        ArrivalDrawKindV1::Interarrival,
                        draw,
                    ));
                    let next_s = candidate_s - unit.ln() / lambdas[state];
                    if next_s <= candidate_s {
                        return Err(EngineV2Error::ModelValidation(
                            "MMPP arrival clock made no representable progress".to_string(),
                        ));
                    }
                    if next_s >= segment_end_s {
                        break;
                    }
                    let at = Tick::from_seconds(next_s)?;
                    if at >= self.horizon {
                        break;
                    }
                    let job = jobs[arrivals.len()];
                    arrivals.push(JobArrival { at, job });
                    if arrivals.len() == jobs.len() {
                        return Ok(arrivals);
                    }
                    candidate_s = next_s;
                    draw = draw
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("MMPP arrival draw"))?;
                }
            }

            if switch_at_s >= horizon_s {
                return Err(EngineV2Error::ModelValidation(format!(
                    "MMPP authority exhausted its horizon before job {}",
                    jobs[arrivals.len()].0
                )));
            }
            segment_start_s = switch_at_s;
            state ^= 1;
            epoch = epoch
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("MMPP state epoch"))?;
        }
        Ok(arrivals)
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.seed_authority.to_le_bytes());
        bytes.extend_from_slice(&self.stream.to_le_bytes());
        bytes.extend_from_slice(&self.job_count_bound.to_le_bytes());
        bytes.extend_from_slice(&self.horizon.raw().to_le_bytes());
        match &self.process {
            ArrivalProcessV1::Poisson(params) => {
                bytes.push(0);
                params.rate_per_s.append_signature(bytes);
            }
            ArrivalProcessV1::Mmpp2(params) => {
                bytes.push(1);
                params.lambda0_per_s.append_signature(bytes);
                params.lambda1_per_s.append_signature(bytes);
                params.q01_per_s.append_signature(bytes);
                params.q10_per_s.append_signature(bytes);
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LegacyArrivalReplayV1 {
    pub job_count_bound: u64,
    pub horizon: Tick,
    pub arrivals: Vec<JobArrival>,
}

impl LegacyArrivalReplayV1 {
    pub(super) fn assignments(&self, jobs: &[JobId]) -> Result<Vec<JobArrival>, EngineV2Error> {
        if self.horizon == Tick::ZERO {
            return Err(EngineV2Error::ModelValidation(
                "legacy replay horizon must be positive".to_string(),
            ));
        }
        let job_count = u64::try_from(jobs.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("arrival replay job count"))?;
        if job_count > self.job_count_bound {
            return Err(EngineV2Error::ModelValidation(format!(
                "arrival replay job count {job_count} exceeds authority bound {}",
                self.job_count_bound
            )));
        }
        if self.arrivals.len() != jobs.len() {
            return Err(EngineV2Error::ModelValidation(format!(
                "arrival replay has {} entries for {} jobs",
                self.arrivals.len(),
                jobs.len()
            )));
        }

        let mut canonical_jobs = jobs.to_vec();
        canonical_jobs.sort_unstable();
        if canonical_jobs.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(EngineV2Error::ModelValidation(
                "arrival replay job set contains duplicates".to_string(),
            ));
        }
        for (entry, expected_job) in self.arrivals.iter().zip(canonical_jobs) {
            if entry.job != expected_job {
                return Err(EngineV2Error::ModelValidation(format!(
                    "arrival replay job {} does not match expected job {}",
                    entry.job.0, expected_job.0
                )));
            }
            if entry.at >= self.horizon {
                return Err(EngineV2Error::ModelValidation(format!(
                    "arrival replay for job {} is outside its strict horizon",
                    entry.job.0
                )));
            }
        }
        Ok(self.arrivals.clone())
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.job_count_bound.to_le_bytes());
        bytes.extend_from_slice(&self.horizon.raw().to_le_bytes());
        append_usize(bytes, self.arrivals.len());
        for arrival in &self.arrivals {
            bytes.extend_from_slice(&arrival.job.0.to_le_bytes());
            bytes.extend_from_slice(&arrival.at.raw().to_le_bytes());
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ArrivalAuthority {
    Static,
    KeyedProcessV1(KeyedArrivalProcessV1),
    LegacyReplayV1(LegacyArrivalReplayV1),
}

impl ArrivalAuthority {
    pub(super) fn validate(
        &self,
        arrivals: &[JobArrival],
        source_catalog: &SourceCatalog,
        profile_catalog: &ProfileCatalog,
    ) -> Result<(), EngineV2Error> {
        let runtime: NativeRuntimeConfig = serde_json::from_value(profile_catalog.runtime.clone())
            .map_err(|error| {
                EngineV2Error::ModelValidation(format!(
                    "arrival authority cannot reconstruct runtime source: {error}"
                ))
            })?;
        let job_count = u64::try_from(source_catalog.jobs.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("arrival job count"))?;
        let expected_authority = arrival_authority_from_source(
            &runtime,
            profile_catalog.seed,
            profile_catalog.horizon,
            job_count,
        )?;
        if *self != expected_authority {
            return Err(EngineV2Error::ModelValidation(
                "arrival authority disagrees with canonical runtime source".to_string(),
            ));
        }
        let mut canonical_arrivals = arrivals.to_vec();
        canonical_arrivals.sort_by_key(|arrival| (arrival.at, arrival.job));

        match self {
            Self::Static => {
                let mut expected = source_catalog
                    .jobs
                    .values()
                    .map(|job| JobArrival {
                        at: job.arrival,
                        job: job.job,
                    })
                    .collect::<Vec<_>>();
                expected.sort_by_key(|arrival| (arrival.at, arrival.job));
                if expected != canonical_arrivals {
                    return Err(EngineV2Error::ModelValidation(
                        "static arrivals disagree with source job contracts".to_string(),
                    ));
                }
                Ok(())
            }
            Self::KeyedProcessV1(authority) => {
                let jobs = source_catalog.jobs.keys().copied().collect::<Vec<_>>();
                let mut expected = authority.generate(&jobs)?;
                expected.sort_by_key(|arrival| (arrival.at, arrival.job));
                if expected != canonical_arrivals {
                    return Err(EngineV2Error::ModelValidation(
                        "keyed arrivals disagree with their process authority".to_string(),
                    ));
                }
                let mut source_arrivals = source_catalog
                    .jobs
                    .values()
                    .map(|job| JobArrival {
                        at: job.arrival,
                        job: job.job,
                    })
                    .collect::<Vec<_>>();
                source_arrivals.sort_by_key(|arrival| (arrival.at, arrival.job));
                if source_arrivals != canonical_arrivals {
                    return Err(EngineV2Error::ModelValidation(
                        "keyed arrivals disagree with source job contracts".to_string(),
                    ));
                }
                Ok(())
            }
            Self::LegacyReplayV1(authority) => {
                let jobs = source_catalog.jobs.keys().copied().collect::<Vec<_>>();
                let mut expected = authority.assignments(&jobs)?;
                expected.sort_by_key(|arrival| (arrival.at, arrival.job));
                if expected != canonical_arrivals {
                    return Err(EngineV2Error::ModelValidation(
                        "legacy arrivals disagree with their replay authority".to_string(),
                    ));
                }
                let mut source_arrivals = source_catalog
                    .jobs
                    .values()
                    .map(|job| JobArrival {
                        at: job.arrival,
                        job: job.job,
                    })
                    .collect::<Vec<_>>();
                source_arrivals.sort_by_key(|arrival| (arrival.at, arrival.job));
                if source_arrivals != canonical_arrivals {
                    return Err(EngineV2Error::ModelValidation(
                        "legacy arrivals disagree with source job contracts".to_string(),
                    ));
                }
                Ok(())
            }
        }
    }

    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"ARR1");
        match self {
            Self::Static => bytes.push(0),
            Self::KeyedProcessV1(authority) => {
                bytes.push(1);
                authority.append_signature(bytes);
            }
            Self::LegacyReplayV1(authority) => {
                bytes.push(2);
                authority.append_signature(bytes);
            }
        }
    }
}
