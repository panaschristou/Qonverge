use super::{
    ControlCoordinate, EngineV2Error, JobId, LoopBound, NodeTemplate, Program, SelectorFormula,
    SpawnSpec, StructuralCoordinateFormula, StructuralPathFormula, TemplateId,
};

pub(crate) fn validate_structural_path_endpoint(
    program: &Program,
    job: JobId,
    endpoint: TemplateId,
    path: &StructuralPathFormula,
) -> Result<(), EngineV2Error> {
    program.validate()?;
    validate_structural_path_endpoint_in_validated_program(program, job, endpoint, path)
}

pub(crate) fn validate_structural_path_endpoint_in_validated_program(
    program: &Program,
    job: JobId,
    endpoint: TemplateId,
    path: &StructuralPathFormula,
) -> Result<(), EngineV2Error> {
    let mut current = program.root(job)?;
    if path.root() != current {
        return Err(EngineV2Error::ModelValidation(
            "structural path root disagrees with the program root".to_string(),
        ));
    }

    for coordinate in path.coordinates() {
        if coordinate.template() != current {
            return Err(EngineV2Error::ModelValidation(format!(
                "structural path expected template {} but names {}",
                current.0,
                coordinate.template().0
            )));
        }
        current = match (program.template(current)?, coordinate) {
            (
                NodeTemplate::Sequence(sequence),
                StructuralCoordinateFormula::Sequence { index, .. },
            ) => {
                let index = constant_structural_selector(*index, "sequence child")?;
                let index = usize::try_from(index)
                    .map_err(|_| EngineV2Error::IdentityOverflow("sequence child index"))?;
                sequence.children.get(index).copied().ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "structural sequence selector is outside its child range".to_string(),
                    )
                })?
            }
            (NodeTemplate::Fork(fork), StructuralCoordinateFormula::ForkChild { index, .. }) => {
                let index = constant_structural_selector(*index, "fork child")?;
                let index = usize::try_from(index)
                    .map_err(|_| EngineV2Error::IdentityOverflow("fork child index"))?;
                fork.children.get(index).copied().ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "structural fork selector is outside its child range".to_string(),
                    )
                })?
            }
            (
                NodeTemplate::Loop(loop_template),
                StructuralCoordinateFormula::Loop { iteration, .. },
            ) => {
                let LoopBound::Count(iterations) = loop_template.bound else {
                    return Err(EngineV2Error::ModelValidation(
                        "runtime loop cannot be represented by a passive structural family"
                            .to_string(),
                    ));
                };
                if iteration.maximum_over(path.domain())? >= iterations {
                    return Err(EngineV2Error::ModelValidation(
                        "structural loop selector exceeds its finite bound".to_string(),
                    ));
                }
                loop_template.body
            }
            (
                NodeTemplate::Conditional(conditional),
                StructuralCoordinateFormula::Conditional { choice, .. },
            ) => {
                let choice = constant_structural_selector(*choice, "conditional branch")?;
                let choice = usize::try_from(choice)
                    .map_err(|_| EngineV2Error::IdentityOverflow("conditional branch index"))?;
                conditional.branches.get(choice).copied().ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "structural conditional selector is outside its branch range".to_string(),
                    )
                })?
            }
            (NodeTemplate::Retry(retry), StructuralCoordinateFormula::Retry { attempt, .. }) => {
                if attempt.maximum_over(path.domain())? >= u64::from(retry.max_attempts) {
                    return Err(EngineV2Error::ModelValidation(
                        "structural retry selector exceeds its attempt bound".to_string(),
                    ));
                }
                retry.body
            }
            (NodeTemplate::Spawn(spawn), StructuralCoordinateFormula::Spawn { generation, .. }) => {
                let count = match (&spawn.spec, spawn.count) {
                    (Some(SpawnSpec::CuttingFragments { count, .. }), None) => *count,
                    (None, Some(count)) => count,
                    (None, None) => {
                        return Err(EngineV2Error::ModelValidation(
                            "unbounded structural spawn requires external decision authority"
                                .to_string(),
                        ))
                    }
                    (Some(_), Some(_)) => {
                        return Err(EngineV2Error::ModelValidation(
                            "structural spawn declares conflicting count authority".to_string(),
                        ))
                    }
                };
                if generation.maximum_over(path.domain())? >= count {
                    return Err(EngineV2Error::ModelValidation(
                        "structural spawn selector exceeds its generation bound".to_string(),
                    ));
                }
                spawn.child
            }
            (
                NodeTemplate::Window(window),
                StructuralCoordinateFormula::Window { generation, .. },
            ) => {
                if generation.maximum_over(path.domain())? >= window.count {
                    return Err(EngineV2Error::ModelValidation(
                        "structural window selector exceeds its generation bound".to_string(),
                    ));
                }
                window.body
            }
            _ => {
                return Err(EngineV2Error::ModelValidation(format!(
                    "structural coordinate kind disagrees with template {}",
                    current.0
                )))
            }
        };
    }

    if current != endpoint {
        return Err(EngineV2Error::ModelValidation(format!(
            "structural path resolves to template {} instead of endpoint {}",
            current.0, endpoint.0
        )));
    }
    Ok(())
}

pub(crate) fn validate_structural_leaf_selectors(
    program: &Program,
    endpoint: TemplateId,
    path: &StructuralPathFormula,
    iteration: SelectorFormula,
    branch: SelectorFormula,
    attempt: SelectorFormula,
) -> Result<(), EngineV2Error> {
    let zero = SelectorFormula::constant(0);
    let mut loop_iteration = zero;
    let mut expected_branch = zero;
    let mut expected_attempt = zero;
    let mut last_spawn_generation = None;
    let mut window_iteration = None;
    for coordinate in path.coordinates() {
        match coordinate {
            StructuralCoordinateFormula::Loop { iteration, .. } => {
                loop_iteration = *iteration;
            }
            StructuralCoordinateFormula::Conditional { choice, .. } => {
                expected_branch = *choice;
            }
            StructuralCoordinateFormula::Retry { attempt, .. } => {
                expected_attempt = *attempt;
            }
            StructuralCoordinateFormula::Spawn {
                template,
                generation,
            } => {
                let NodeTemplate::Spawn(spawn) = program.template(*template)? else {
                    return Err(EngineV2Error::ModelValidation(format!(
                        "structural spawn coordinate names non-spawn template {}",
                        template.0
                    )));
                };
                last_spawn_generation = Some(*generation);
                if matches!(spawn.spec, Some(SpawnSpec::CuttingFragments { .. })) {
                    // A cutting child is a new CursorState with inherited scope but no
                    // inherited loop, branch, or retry frames.
                    loop_iteration = window_iteration.unwrap_or(zero);
                    expected_branch = zero;
                    expected_attempt = zero;
                }
            }
            StructuralCoordinateFormula::Window { generation, .. } => {
                window_iteration = Some(*generation);
                loop_iteration = *generation;
            }
            StructuralCoordinateFormula::Sequence { .. }
            | StructuralCoordinateFormula::ForkChild { .. } => {}
        }
    }
    let expected_iteration = match program.template(endpoint)? {
        NodeTemplate::Operation(operation) if operation.iteration_partition.is_some() => {
            last_spawn_generation.unwrap_or(loop_iteration)
        }
        NodeTemplate::Operation(_)
        | NodeTemplate::Transfer(_)
        | NodeTemplate::Acquire(_)
        | NodeTemplate::Release(_) => loop_iteration,
        _ => {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} is not an executable structural leaf",
                endpoint.0
            )))
        }
    };

    if iteration != expected_iteration || branch != expected_branch || attempt != expected_attempt {
        return Err(EngineV2Error::ModelValidation(
            "structural leaf selectors disagree with cursor identity semantics".to_string(),
        ));
    }
    if let NodeTemplate::Operation(operation) = program.template(endpoint)? {
        if let Some(partition) = operation.iteration_partition {
            if iteration.maximum_over(path.domain())? >= partition.count {
                return Err(EngineV2Error::ModelValidation(
                    "structural leaf iteration exceeds its operation partition".to_string(),
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn constant_structural_coordinate(
    coordinate: ControlCoordinate,
) -> StructuralCoordinateFormula {
    match coordinate {
        ControlCoordinate::Sequence { template, index } => StructuralCoordinateFormula::Sequence {
            template,
            index: SelectorFormula::constant(index),
        },
        ControlCoordinate::ForkChild { template, index } => {
            StructuralCoordinateFormula::ForkChild {
                template,
                index: SelectorFormula::constant(u64::from(index)),
            }
        }
        ControlCoordinate::Loop {
            template,
            iteration,
        } => StructuralCoordinateFormula::Loop {
            template,
            iteration: SelectorFormula::constant(iteration),
        },
        ControlCoordinate::Conditional { template, choice } => {
            StructuralCoordinateFormula::Conditional {
                template,
                choice: SelectorFormula::constant(u64::from(choice)),
            }
        }
        ControlCoordinate::Retry { template, attempt } => StructuralCoordinateFormula::Retry {
            template,
            attempt: SelectorFormula::constant(u64::from(attempt)),
        },
        ControlCoordinate::Spawn {
            template,
            generation,
        } => StructuralCoordinateFormula::Spawn {
            template,
            generation: SelectorFormula::constant(generation),
        },
        ControlCoordinate::Window {
            template,
            generation,
        } => StructuralCoordinateFormula::Window {
            template,
            generation: SelectorFormula::constant(generation),
        },
    }
}

fn constant_structural_selector(
    selector: SelectorFormula,
    authority: &'static str,
) -> Result<u64, EngineV2Error> {
    selector.constant_value().ok_or_else(|| {
        EngineV2Error::ModelValidation(format!(
            "{authority} selector must be constant within one structural family"
        ))
    })
}
