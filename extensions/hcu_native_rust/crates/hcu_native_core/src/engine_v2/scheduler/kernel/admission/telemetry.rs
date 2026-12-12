use super::{AdmissionCandidate, AdmissionOrder};

thread_local! {
    static ADMISSION_ORDER_TRANSITION_PROFILE_TRACKING: std::cell::Cell<bool> =
        const { std::cell::Cell::new(true) };
    static ADMISSION_ORDER_REBUILD_FOOTPRINT: std::cell::Cell<[u64; 26]> = const {
        std::cell::Cell::new([0; 26])
    };
}

pub(in crate::engine_v2) fn set_admission_order_transition_profile_tracking_for_test(
    enabled: bool,
) {
    ADMISSION_ORDER_TRANSITION_PROFILE_TRACKING.set(enabled);
}

pub(in crate::engine_v2::scheduler::kernel) fn admission_order_transition_profile_tracking_enabled(
) -> bool {
    ADMISSION_ORDER_TRANSITION_PROFILE_TRACKING.get()
}

pub(in crate::engine_v2) fn reset_admission_order_rebuild_footprint_for_test() {
    ADMISSION_ORDER_REBUILD_FOOTPRINT.set([0; 26]);
}

pub(in crate::engine_v2) fn admission_order_rebuild_footprint_for_test() -> [u64; 26] {
    ADMISSION_ORDER_REBUILD_FOOTPRINT.get()
}

pub(in crate::engine_v2::scheduler::kernel) fn record_admission_order_continuation_for_test(
    retained: bool,
) {
    if !admission_order_transition_profile_tracking_enabled() {
        return;
    }
    ADMISSION_ORDER_REBUILD_FOOTPRINT.with(|cell| {
        let mut footprint = cell.get();
        footprint[23] += 1;
        footprint[24] += u64::from(retained);
        footprint[25] += u64::from(!retained);
        cell.set(footprint);
    });
}

pub(in crate::engine_v2::scheduler::kernel) fn record_admission_order_rebuild_for_test(
    previous: &AdmissionOrder,
    next: &AdmissionOrder,
    selected: &AdmissionCandidate,
    internally_timed: bool,
    zero_duration: bool,
) {
    if !admission_order_transition_profile_tracking_enabled() {
        return;
    }
    let mut old_live = 0_u64;
    let mut next_live = 0_u64;
    let mut retained = 0_u64;
    let mut added = 0_u64;
    let mut removed_other = 0_u64;
    let mut changed_candidate = 0_u64;
    let mut changed_rank = 0_u64;
    let previous_selected_live = previous.live.contains(&selected.candidate.instance);
    let next_selected_live = next.live.contains(&selected.candidate.instance);
    let selected_removed = u64::from(!next_selected_live);

    for (candidate, rank) in previous.ranked_entries() {
        if !previous.live.contains(&candidate.candidate.instance) {
            continue;
        }
        old_live += 1;
        let matching = next.ranked_entries().find(|(next_candidate, _)| {
            next.live.contains(&next_candidate.candidate.instance)
                && next_candidate.candidate.instance == candidate.candidate.instance
        });
        if candidate.candidate.instance == selected.candidate.instance {
            continue;
        }
        let Some((next_candidate, next_rank)) = matching else {
            removed_other += 1;
            continue;
        };
        retained += 1;
        changed_candidate += u64::from(
            next_candidate.candidate != candidate.candidate
                || next_candidate.ready != candidate.ready,
        );
        changed_rank += u64::from(next_rank != rank);
    }

    for (candidate, _) in next.ranked_entries() {
        if !next.live.contains(&candidate.candidate.instance) {
            continue;
        }
        next_live += 1;
        let existed = previous.ranked_entries().any(|(old_candidate, _)| {
            previous.live.contains(&old_candidate.candidate.instance)
                && old_candidate.candidate.instance == candidate.candidate.instance
        });
        added += u64::from(!existed);
    }

    let rank_regime_changed = u64::from(previous.rank_regime != next.rank_regime);
    let time_changed = u64::from(previous.planned_at != next.planned_at);
    let policy_changed = u64::from(previous.policy != next.policy);
    let incrementally_reconcilable = u64::from(
        selected_removed == 1
            && removed_other == 0
            && changed_candidate == 0
            && changed_rank == 0
            && rank_regime_changed == 0
            && time_changed == 0
            && policy_changed == 0,
    );
    let unchanged_except_selected = u64::from(incrementally_reconcilable == 1 && added == 0);
    let endpoint_reconcilable = u64::from(
        selected_removed == 1
            && removed_other == 0
            && changed_candidate == 0
            && time_changed == 0
            && policy_changed == 0,
    );
    let added_bucket = match added {
        0 => 18,
        1 => 19,
        2 => 20,
        _ => 21,
    };

    ADMISSION_ORDER_REBUILD_FOOTPRINT.with(|cell| {
        let mut footprint = cell.get();
        footprint[0] += 1;
        footprint[1] += u64::from(internally_timed);
        footprint[2] += u64::from(zero_duration);
        footprint[3] += old_live;
        footprint[4] += next_live;
        footprint[5] += selected_removed;
        footprint[6] += retained;
        footprint[7] += added;
        footprint[8] += removed_other;
        footprint[9] += changed_candidate;
        footprint[10] += changed_rank;
        footprint[11] += rank_regime_changed;
        footprint[12] += time_changed;
        footprint[13] += policy_changed;
        footprint[14] += unchanged_except_selected;
        footprint[15] += incrementally_reconcilable;
        footprint[16] += retained;
        footprint[17] += retained + added;
        footprint[added_bucket] += 1;
        footprint[22] += endpoint_reconcilable;
        debug_assert!(!previous_selected_live || selected_removed == 1);
        cell.set(footprint);
    });
}
