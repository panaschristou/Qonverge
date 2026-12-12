use super::*;
use crate::engine_v2::{ExecutionScope, JobId, TemplateId};

#[test]
fn affinity_signature_distinguishes_execution_scope() {
    let resource = ResourceId(1);
    let specs = vec![PartitionSpec::new(
        LaneId(0),
        CapacityVector::new(1, 0, 0, 0, 0),
    )];
    let root_identity = LogicalOpId::new(JobId(1), TemplateId(2), 3, 4, 5, 6);
    let scoped_identity = root_identity
        .clone()
        .with_scope(ExecutionScope::root().child(TemplateId(9), 1));
    let mut root = PartitionedDevice::new(resource, specs.clone(), 0).unwrap();
    root.affinity.insert(root_identity, LaneId(0));
    let mut scoped = PartitionedDevice::new(resource, specs, 0).unwrap();
    scoped.affinity.insert(scoped_identity, LaneId(0));

    assert_ne!(root.normalized_signature(), scoped.normalized_signature());
}
