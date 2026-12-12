use super::fixtures::*;
use super::*;

#[test]
fn four_stage_job_lowers_to_four_operations_one_compact_root_and_one_arrival() {
    let lowered = lower_native_jobs(&config(), vec![four_stage_job(41, 1.25e-6)]).unwrap();

    assert_eq!(lowered.arrival_authority, ArrivalAuthority::Static);
    assert_eq!(lowered.program.job_count(), 1);
    assert_eq!(lowered.program.operation_template_count(), 4);
    assert_eq!(lowered.program.template_count(), 7);
    assert_eq!(lowered.arrivals.len(), 1);
    assert_eq!(lowered.arrivals[0].job, JobId(41));
    assert_eq!(lowered.arrivals[0].at.raw(), 1_250_000);
    let events = lowered.initial_arrival_events().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].key.at.raw(), 1_250_000);
    assert_eq!(events[0].key.sequence, SequenceId(0));
    assert_eq!(events[0].payload, EventPayload::Arrive(JobId(41)));
    assert_eq!(lowered.resources.resource_count(), 6);
    lowered.program.validate().unwrap();
    lowered.resources.validate().unwrap();
    lowered.profile_catalog.validate().unwrap();

    let root = lowered.mappings.job_roots[&JobId(41)];
    let NodeTemplate::Sequence(sequence) = lowered.program.template(root).unwrap() else {
        panic!("job root was not a compact sequence");
    };
    assert_eq!(sequence.children.len(), 6);
}
