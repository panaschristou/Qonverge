use super::*;
use crate::engine_v2::SpawnTemplate;

#[test]
fn step_rejects_invalid_revision_before_boundary_lookup_without_mutation() {
    let mut state = SchedulerState::default();
    state.validate_program_if_changed().unwrap();
    let validated_revision = state.validated_program_revision;

    state
        .program
        .insert(
            TemplateId(2),
            NodeTemplate::Spawn(SpawnTemplate {
                child: TemplateId(3),
                count: Some(1),
                spec: None,
            }),
        )
        .unwrap();
    assert_ne!(
        state.validated_program_revision,
        Some(state.program.revision())
    );
    assert!(Kernel::peek_next_boundary(&state).is_none());
    let before = state.normalized_signature();

    let error = Kernel::step(&mut state).unwrap_err();

    assert!(
        matches!(
            &error,
            EngineV2Error::ModelValidation(message)
                if message == "template 2 references unknown template 3"
        ),
        "unexpected step error: {error:?}"
    );
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.validated_program_revision, validated_revision);
}
