use super::snapshot::CanonicalEffectSnapshot;
use super::{validation_error, EngineV2Error};

pub(super) fn validate_batch_identities(
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    for edit in &snapshot.batch_formations {
        if [edit.before.as_ref(), edit.after.as_ref()]
            .into_iter()
            .flatten()
            .any(|endpoint| endpoint.key != edit.key)
        {
            return Err(validation_error(
                "batch formation endpoint has a mismatched identity",
            ));
        }
    }
    for edit in &snapshot.batch_completion_anchors {
        if [edit.before.as_ref(), edit.after.as_ref()]
            .into_iter()
            .flatten()
            .any(|endpoint| {
                endpoint.resource != edit.key.resource || endpoint.batch != edit.key.batch
            })
        {
            return Err(validation_error(
                "batch completion anchor endpoint has a mismatched identity",
            ));
        }
    }
    for edit in &snapshot.batch_completion_issuances {
        if [edit.before.as_ref(), edit.after.as_ref()]
            .into_iter()
            .flatten()
            .any(|endpoint| endpoint.key != edit.key)
        {
            return Err(validation_error(
                "batch completion issuance endpoint has a mismatched identity",
            ));
        }
    }
    for edit in &snapshot.batch_completion_dependencies {
        if [edit.before.as_ref(), edit.after.as_ref()]
            .into_iter()
            .flatten()
            .any(|endpoint| endpoint.key != edit.key)
        {
            return Err(validation_error(
                "batch completion dependency endpoint has a mismatched identity",
            ));
        }
    }
    Ok(())
}
