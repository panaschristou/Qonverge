use super::types::QecIntervalScope;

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
mod tests {
    use super::*;

    #[test]
    fn derives_stage_interval_from_all_active_dqc_execution() {
        let derived =
            QecIntervalDerivation::derive(QecIntervalScope::Stage, 10.0, 3, 5, 2.0, 4, 99.0);
        assert!((derived.active_exec_total_s - 0.0003).abs() < 1e-15);
        assert!((derived.protected_interval_s - derived.active_exec_total_s).abs() < 1e-15);
    }

    #[test]
    fn derives_batch_interval_from_configured_executions() {
        let derived =
            QecIntervalDerivation::derive(QecIntervalScope::PubGroup, 10.0, 3, 5, 2.0, 4, 99.0);
        assert!((derived.active_exec_total_s - 0.0003).abs() < 1e-15);
        assert!((derived.protected_interval_s - 0.00004).abs() < 1e-15);
    }

    #[test]
    fn circuit_shot_and_batch_fall_back_to_active_total_when_circuit_len_missing() {
        for scope in [
            QecIntervalScope::Pub,
            QecIntervalScope::Shot,
            QecIntervalScope::PubGroup,
        ] {
            let derived = QecIntervalDerivation::derive(scope, 0.0, 3, 5, 2.0, 4, 0.123);
            assert!((derived.active_exec_total_s - 0.123).abs() < 1e-15);
            assert!((derived.protected_interval_s - 0.123).abs() < 1e-15);
        }
    }

    #[test]
    fn normalizes_unknown_scope_to_stage() {
        assert_eq!(normalize_interval_scope(""), QecIntervalScope::Stage);
        assert_eq!(normalize_interval_scope("stage"), QecIntervalScope::Stage);
        assert_eq!(
            normalize_interval_scope("not-a-scope"),
            QecIntervalScope::Stage
        );
    }
}
