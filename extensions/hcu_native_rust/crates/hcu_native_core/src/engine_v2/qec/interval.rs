#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub(crate) enum QecIntervalScope {
    Pub,
    Shot,
    PubGroup,
    #[default]
    Stage,
}

impl QecIntervalScope {
    pub(crate) fn from_str(value: &str) -> Option<Self> {
        match value {
            "pub" | "circuit" => Some(Self::Pub),
            "shot" => Some(Self::Shot),
            "pub_group" | "batch" => Some(Self::PubGroup),
            "stage" => Some(Self::Stage),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct QecIntervalDerivation {
    pub(crate) scope: QecIntervalScope,
    pub(crate) active_exec_total_s: f64,
    pub(crate) protected_interval_s: f64,
}

impl QecIntervalDerivation {
    pub(crate) fn derive(
        scope: QecIntervalScope,
        circuit_len_us: f64,
        num_circuits: i64,
        shots: i64,
        exec_multiplier: f64,
        interval_batch_executions: i64,
        active_exec_total_fallback_s: f64,
    ) -> Self {
        let circuit_len_s = circuit_len_us.max(0.0) * 1e-6;
        let formula_active_s = circuit_len_s
            * num_circuits.max(1) as f64
            * shots.max(1) as f64
            * exec_multiplier.max(0.0);
        let active_exec_total_s = if formula_active_s > 0.0 {
            formula_active_s
        } else {
            active_exec_total_fallback_s.max(0.0)
        };
        let protected_interval_s = match scope {
            QecIntervalScope::Pub | QecIntervalScope::Shot => {
                if circuit_len_s > 0.0 {
                    circuit_len_s
                } else {
                    active_exec_total_s
                }
            }
            QecIntervalScope::PubGroup => {
                if circuit_len_s > 0.0 {
                    circuit_len_s * interval_batch_executions.max(1) as f64
                } else {
                    active_exec_total_s
                }
            }
            QecIntervalScope::Stage => active_exec_total_s,
        };
        Self {
            scope,
            active_exec_total_s,
            protected_interval_s: protected_interval_s.max(0.0),
        }
    }
}

pub(crate) fn normalize_interval_scope(value: &str) -> QecIntervalScope {
    let normalized = value.trim().to_lowercase();
    if normalized.is_empty() {
        return QecIntervalScope::Stage;
    }
    QecIntervalScope::from_str(&normalized).unwrap_or(QecIntervalScope::Stage)
}

#[cfg(test)]
#[path = "../tests/qec/interval.rs"]
mod tests;
