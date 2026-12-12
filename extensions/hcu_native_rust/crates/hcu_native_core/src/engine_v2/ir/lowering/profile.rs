use super::{
    append_json_value, append_string, append_usize, append_value_map, gb_to_bytes, json_path,
    ordered_map, validate_runtime, BTreeMap, BTreeSet, DqcAllocationProfile, DurationTick,
    EngineV2Error, NativeConfig, NativeRuntimeConfig, PlanningRule, ResourceId, SourceF64, Tick,
    Value,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeviceProfile {
    pub resource: ResourceId,
    pub source_id: String,
    pub base: String,
    pub source_num_devices: u64,
    pub lane_capacity: u32,
    pub source_memory_gb: SourceF64,
    pub memory_bytes: u64,
    pub qubits: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteProfile {
    pub source: ResourceId,
    pub destination: ResourceId,
    pub source_name: String,
    pub destination_name: String,
    pub latency: DurationTick,
    pub bandwidth_bytes_per_s: SourceF64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RouteMode {
    ShortestPathLatency,
}

impl RouteMode {
    pub(super) fn parse(value: &str) -> Result<Self, EngineV2Error> {
        match value {
            "" | "shortest_path_latency" => Ok(Self::ShortestPathLatency),
            _ => Err(EngineV2Error::ModelValidation(format!(
                "unsupported task route mode {value}"
            ))),
        }
    }

    pub(super) fn tag(self) -> u8 {
        match self {
            Self::ShortestPathLatency => 0,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskRouteDescriptor {
    pub source: ResourceId,
    pub destination: ResourceId,
    pub source_name: String,
    pub destination_name: String,
    pub mode: RouteMode,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProfileCatalog {
    pub schema_version: u64,
    pub horizon: DurationTick,
    pub seed: u64,
    pub source_dqc_allocation_mode: String,
    pub dqc_allocation: DqcAllocationProfile,
    pub source_dqc_partition_count: u64,
    pub dqc_partition_count: u64,
    pub dqc_partition_qubits: u32,
    pub policy_name: String,
    pub policy_params: BTreeMap<String, Value>,
    pub runtime: Value,
    pub runtime_times: BTreeMap<String, DurationTick>,
    pub runtime_scalars: BTreeMap<String, SourceF64>,
    pub config_metadata: BTreeMap<String, Value>,
    pub devices: BTreeMap<String, DeviceProfile>,
    pub routes: Vec<RouteProfile>,
}

pub(super) fn canonical_arrival_mode(mode: &str) -> Result<&'static str, EngineV2Error> {
    match mode.trim().to_ascii_lowercase().as_str() {
        "" | "static" => Ok("static"),
        "poisson" => Ok("poisson"),
        "mmpp" | "mmpp2" => Ok("mmpp2"),
        "legacy_replay" | "legacy_replay_v1" => Ok("legacy_replay_v1"),
        _ => Err(EngineV2Error::ModelValidation(format!(
            "unsupported arrival authority mode {mode}"
        ))),
    }
}

pub(super) fn parse_legacy_arrival_tick(job_id: i64, source: &str) -> Result<Tick, EngineV2Error> {
    let raw = source.parse::<i128>().map_err(|error| {
        EngineV2Error::ModelValidation(format!(
            "legacy arrival tick for job {job_id} is invalid: {error}"
        ))
    })?;
    Tick::new(raw)
}

pub(super) fn canonical_runtime_source(
    runtime: &NativeRuntimeConfig,
) -> Result<NativeRuntimeConfig, EngineV2Error> {
    let mut canonical = runtime.clone();
    let arrival_mode = canonical_arrival_mode(&canonical.arrival.mode)?;
    canonical.arrival.mode = arrival_mode.to_string();
    if arrival_mode == "legacy_replay_v1" {
        for entry in &mut canonical.arrival.legacy_replay {
            entry.arrival_tick = parse_legacy_arrival_tick(entry.job_id, &entry.arrival_tick)?
                .raw()
                .to_string();
        }
    }
    canonical
        .arrival
        .legacy_replay
        .sort_by_key(|entry| entry.job_id);
    if canonical.planning.enabled {
        canonical.planning.rule = match PlanningRule::parse(&canonical.planning.rule)? {
            PlanningRule::Spt => "spt",
            PlanningRule::Lpt => "lpt",
            PlanningRule::Fifo => "fifo",
        }
        .to_string();
    }
    // The manifest is authenticated separately as PlanningAuthority. Keeping the
    // redundant transport copy in ProfileCatalog would make equivalent supplied
    // and Rust-derived authorities produce different scheduler signatures.
    canonical.planning.manifest = None;
    Ok(canonical)
}

impl ProfileCatalog {
    pub(super) fn from_native(
        config: &NativeConfig,
        resource_ids: &BTreeMap<String, ResourceId>,
    ) -> Result<Self, EngineV2Error> {
        let horizon = DurationTick::from_seconds(config.sim.horizon_s)?;
        let dqc_allocation = DqcAllocationProfile::parse(&config.sim.dqc_allocation_mode)?;
        let dqc_partition_qubits =
            u32::try_from(config.sim.dqc_partition_qubits).map_err(|_| {
                EngineV2Error::ModelValidation(
                    "DQC partition qubits must be nonnegative and fit u32".to_string(),
                )
            })?;
        let runtime_source = canonical_runtime_source(&config.runtime)?;
        let (runtime_times, runtime_scalars) = validate_runtime(&runtime_source)?;
        let runtime = serde_json::to_value(&runtime_source).map_err(|error| {
            EngineV2Error::ModelValidation(format!("runtime configuration is invalid: {error}"))
        })?;

        let mut devices = BTreeMap::new();
        for node in &config.graph.nodes {
            let resource = *resource_ids
                .get(&node.id)
                .ok_or_else(|| EngineV2Error::UnknownResource(node.id.clone()))?;
            let lane_capacity = u32::try_from(node.num_devices.max(1)).map_err(|_| {
                EngineV2Error::ModelValidation(format!(
                    "device {} lane count does not fit u32",
                    node.id
                ))
            })?;
            let source_memory_gb =
                SourceF64::nonnegative(node.memory_gb, &format!("device {} memory", node.id))?;
            let memory_bytes = gb_to_bytes(node.memory_gb, &format!("device {} memory", node.id))?;
            let qubits = u32::try_from(node.qubits).map_err(|_| {
                EngineV2Error::ModelValidation(format!(
                    "device {} qubits must be nonnegative and fit u32",
                    node.id
                ))
            })?;
            let profile = DeviceProfile {
                resource,
                source_id: node.id.clone(),
                base: node.base.clone(),
                source_num_devices: u64::try_from(node.num_devices)
                    .map_err(|_| EngineV2Error::IdentityOverflow("source device count"))?,
                lane_capacity,
                source_memory_gb,
                memory_bytes,
                qubits,
            };
            if devices.insert(node.id.clone(), profile).is_some() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "duplicate device {}",
                    node.id
                )));
            }
        }

        let mut route_keys = BTreeSet::new();
        let mut routes = Vec::with_capacity(config.graph.edges.len());
        for edge in &config.graph.edges {
            let source = *resource_ids
                .get(&edge.src)
                .ok_or_else(|| EngineV2Error::UnknownResource(edge.src.clone()))?;
            let destination = *resource_ids
                .get(&edge.dst)
                .ok_or_else(|| EngineV2Error::UnknownResource(edge.dst.clone()))?;
            if !route_keys.insert((source, destination)) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "duplicate route {} -> {}",
                    edge.src, edge.dst
                )));
            }
            routes.push(RouteProfile {
                source,
                destination,
                source_name: edge.src.clone(),
                destination_name: edge.dst.clone(),
                latency: DurationTick::from_seconds(edge.latency_s)?,
                bandwidth_bytes_per_s: SourceF64::positive(
                    edge.bandwidth_bps,
                    &format!("route {} -> {} bandwidth", edge.src, edge.dst),
                )?,
            });
        }
        routes.sort_by_key(|route| (route.source, route.destination));

        let catalog = Self {
            schema_version: config.schema_version,
            horizon,
            seed: config.sim.seed,
            source_dqc_allocation_mode: config.sim.dqc_allocation_mode.clone(),
            dqc_allocation,
            source_dqc_partition_count: u64::try_from(config.sim.dqc_partition_count)
                .map_err(|_| EngineV2Error::IdentityOverflow("DQC partition count"))?,
            dqc_partition_count: u64::try_from(config.sim.dqc_partition_count.max(1))
                .map_err(|_| EngineV2Error::IdentityOverflow("DQC partition count"))?,
            dqc_partition_qubits,
            policy_name: config.policy.name.clone(),
            policy_params: ordered_map(&config.policy.params),
            runtime,
            runtime_times,
            runtime_scalars,
            config_metadata: ordered_map(&config.metadata),
            devices,
            routes,
        };
        catalog.validate()?;
        Ok(catalog)
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        if DqcAllocationProfile::parse(&self.source_dqc_allocation_mode)? != self.dqc_allocation {
            return Err(EngineV2Error::ModelValidation(
                "source and effective DQC allocation modes disagree".to_string(),
            ));
        }
        if self.dqc_partition_count != self.source_dqc_partition_count.max(1) {
            return Err(EngineV2Error::ModelValidation(
                "source and effective DQC partition counts disagree".to_string(),
            ));
        }
        let mut resources = BTreeSet::new();
        for (index, (name, device)) in self.devices.iter().enumerate() {
            if name != &device.source_id {
                return Err(EngineV2Error::ModelValidation(format!(
                    "device profile key {name} disagrees with source id {}",
                    device.source_id
                )));
            }
            if !resources.insert(device.resource) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "resource {} has more than one device profile",
                    device.resource.0
                )));
            }
            let expected_resource = ResourceId(
                u32::try_from(index)
                    .map_err(|_| EngineV2Error::IdentityOverflow("resource profile"))?
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("resource profile"))?,
            );
            if device.resource != expected_resource {
                return Err(EngineV2Error::ModelValidation(format!(
                    "device {name} has noncanonical resource id {}",
                    device.resource.0
                )));
            }
            if device.lane_capacity == 0 {
                return Err(EngineV2Error::ModelValidation(format!(
                    "device {name} has zero canonical lane capacity"
                )));
            }
            let expected_lanes = u32::try_from(device.source_num_devices.max(1)).map_err(|_| {
                EngineV2Error::ModelValidation(format!(
                    "device {name} source lane count does not fit u32"
                ))
            })?;
            if device.lane_capacity != expected_lanes
                || gb_to_bytes(device.source_memory_gb.to_f64(), "device profile memory")?
                    != device.memory_bytes
                || device.base.is_empty()
            {
                return Err(EngineV2Error::ModelValidation(format!(
                    "device {name} canonical capacity fields disagree"
                )));
            }
        }
        if self.routes.windows(2).any(|pair| {
            (pair[0].source, pair[0].destination) >= (pair[1].source, pair[1].destination)
        }) {
            return Err(EngineV2Error::ModelValidation(
                "route profiles are not in strict canonical order".to_string(),
            ));
        }
        let mut routes = BTreeSet::new();
        for route in &self.routes {
            if !resources.contains(&route.source) || !resources.contains(&route.destination) {
                return Err(EngineV2Error::ModelValidation(
                    "route profile references an unknown device resource".to_string(),
                ));
            }
            if !routes.insert((route.source, route.destination)) {
                return Err(EngineV2Error::ModelValidation(
                    "route profile contains a duplicate endpoint pair".to_string(),
                ));
            }
            let source = self.devices.get(&route.source_name).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "route source name {} is not a device",
                    route.source_name
                ))
            })?;
            let destination = self.devices.get(&route.destination_name).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "route destination name {} is not a device",
                    route.destination_name
                ))
            })?;
            if source.resource != route.source || destination.resource != route.destination {
                return Err(EngineV2Error::ModelValidation(
                    "route endpoint names disagree with resource IDs".to_string(),
                ));
            }
            if !(route.bandwidth_bytes_per_s.to_f64().is_finite()
                && route.bandwidth_bytes_per_s.to_f64() > 0.0)
            {
                return Err(EngineV2Error::ModelValidation(
                    "route bandwidth must be finite and strictly positive".to_string(),
                ));
            }
        }
        for (path, source) in &self.runtime_scalars {
            let value = json_path(&self.runtime, path.strip_prefix("runtime.").unwrap_or(path))
                .and_then(Value::as_f64)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(format!(
                        "validated runtime scalar {path} is absent or nonnumeric"
                    ))
                })?;
            if value.to_bits() != source.to_f64().to_bits() {
                return Err(EngineV2Error::ModelValidation(format!(
                    "validated runtime scalar {path} disagrees with source JSON"
                )));
            }
        }
        for (path, duration) in &self.runtime_times {
            let source = self.runtime_scalars.get(path).ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "runtime duration {path} has no validated source scalar"
                ))
            })?;
            if DurationTick::from_seconds(source.to_f64())? != *duration {
                return Err(EngineV2Error::ModelValidation(format!(
                    "runtime duration {path} disagrees with its source scalar"
                )));
            }
        }
        let typed_runtime: NativeRuntimeConfig = serde_json::from_value(self.runtime.clone())
            .map_err(|error| {
                EngineV2Error::ModelValidation(format!(
                    "validated runtime JSON cannot reconstruct its typed schema: {error}"
                ))
            })?;
        let canonical_typed_runtime = canonical_runtime_source(&typed_runtime)?;
        let canonical_runtime =
            serde_json::to_value(&canonical_typed_runtime).map_err(|error| {
                EngineV2Error::ModelValidation(format!(
                    "validated typed runtime cannot be serialized canonically: {error}"
                ))
            })?;
        if self.runtime != canonical_runtime {
            return Err(EngineV2Error::ModelValidation(
                "runtime JSON contains fields outside the explicit typed schema".to_string(),
            ));
        }
        let (expected_times, expected_scalars) = validate_runtime(&canonical_typed_runtime)?;
        if self.runtime_times != expected_times || self.runtime_scalars != expected_scalars {
            return Err(EngineV2Error::ModelValidation(
                "validated runtime artifacts are incomplete or contradictory".to_string(),
            ));
        }
        Ok(())
    }

    pub fn normalized_signature(&self) -> Vec<u8> {
        let mut bytes = b"PFC1".to_vec();
        bytes.extend_from_slice(&self.schema_version.to_le_bytes());
        bytes.extend_from_slice(&self.horizon.raw().to_le_bytes());
        bytes.extend_from_slice(&self.seed.to_le_bytes());
        append_string(&mut bytes, &self.source_dqc_allocation_mode);
        bytes.push(self.dqc_allocation.tag());
        bytes.extend_from_slice(&self.source_dqc_partition_count.to_le_bytes());
        bytes.extend_from_slice(&self.dqc_partition_count.to_le_bytes());
        bytes.extend_from_slice(&self.dqc_partition_qubits.to_le_bytes());
        append_string(&mut bytes, &self.policy_name);
        append_value_map(&mut bytes, &self.policy_params);
        append_json_value(&mut bytes, &self.runtime);
        append_usize(&mut bytes, self.runtime_times.len());
        for (name, duration) in &self.runtime_times {
            append_string(&mut bytes, name);
            bytes.extend_from_slice(&duration.raw().to_le_bytes());
        }
        append_usize(&mut bytes, self.runtime_scalars.len());
        for (name, value) in &self.runtime_scalars {
            append_string(&mut bytes, name);
            value.append_signature(&mut bytes);
        }
        append_value_map(&mut bytes, &self.config_metadata);
        append_usize(&mut bytes, self.devices.len());
        for (name, device) in &self.devices {
            append_string(&mut bytes, name);
            bytes.extend_from_slice(&device.resource.0.to_le_bytes());
            append_string(&mut bytes, &device.source_id);
            append_string(&mut bytes, &device.base);
            bytes.extend_from_slice(&device.source_num_devices.to_le_bytes());
            bytes.extend_from_slice(&device.lane_capacity.to_le_bytes());
            device.source_memory_gb.append_signature(&mut bytes);
            bytes.extend_from_slice(&device.memory_bytes.to_le_bytes());
            bytes.extend_from_slice(&device.qubits.to_le_bytes());
        }
        append_usize(&mut bytes, self.routes.len());
        for route in &self.routes {
            bytes.extend_from_slice(&route.source.0.to_le_bytes());
            bytes.extend_from_slice(&route.destination.0.to_le_bytes());
            append_string(&mut bytes, &route.source_name);
            append_string(&mut bytes, &route.destination_name);
            bytes.extend_from_slice(&route.latency.raw().to_le_bytes());
            route.bandwidth_bytes_per_s.append_signature(&mut bytes);
        }
        bytes
    }
}
