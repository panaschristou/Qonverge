use super::*;

const REVISION_ONE: u64 = 1;
const REVISION_TWO: u64 = 2;

fn test_shape(key: u64) -> StructuralShape {
    StructuralShape::test(key)
}

#[test]
fn fingerprint_collisions_require_exact_structural_equality() {
    let mut interner = StructuralInterner::with_entry_budget(4);
    let first = interner
        .intern_with_fingerprint_for_test(REVISION_ONE, test_shape(11), 7)
        .unwrap();
    let second = interner
        .intern_with_fingerprint_for_test(REVISION_ONE, test_shape(13), 7)
        .unwrap();

    assert_ne!(first, second);
    assert_eq!(interner.resolve(first), Some(&test_shape(11)));
    assert_eq!(interner.resolve(second), Some(&test_shape(13)));
    assert_eq!(interner.stats().hits, 0);
    assert_eq!(interner.stats().misses, 2);
    assert_eq!(interner.stats().exact_comparisons, 1);
}

#[test]
fn stale_generations_cannot_resolve_after_deterministic_eviction() {
    let mut interner = StructuralInterner::with_entry_budget(1);
    let first = interner.intern(REVISION_ONE, test_shape(1)).unwrap();
    let second = interner.intern(REVISION_ONE, test_shape(2)).unwrap();

    assert_eq!(first.slot, second.slot);
    assert_ne!(first.generation, second.generation);
    assert_eq!(interner.resolve(first), None);
    assert_eq!(interner.resolve(second), Some(&test_shape(2)));
    assert_eq!(interner.stats().evictions, 1);
}

#[test]
fn revision_changes_invalidate_every_old_handle() {
    let mut interner = StructuralInterner::with_entry_budget(2);
    let old = interner.intern(REVISION_ONE, test_shape(1)).unwrap();
    let new = interner.intern(REVISION_TWO, test_shape(1)).unwrap();

    assert_eq!(old.slot, new.slot);
    assert_ne!(old.revision, new.revision);
    assert_eq!(interner.resolve(old), None);
    assert_eq!(interner.resolve(new), Some(&test_shape(1)));
    assert_eq!(interner.stats().invalidations, 1);
}

#[test]
fn lru_eviction_and_slot_reuse_are_deterministic() {
    fn run() -> (
        Vec<ShapeHandle>,
        InternerStats,
        Vec<(ShapeHandle, StructuralShape)>,
    ) {
        let mut interner = StructuralInterner::with_entry_budget(2);
        let one = interner.intern(REVISION_ONE, test_shape(1)).unwrap();
        let two = interner.intern(REVISION_ONE, test_shape(2)).unwrap();
        assert_eq!(interner.intern(REVISION_ONE, test_shape(1)).unwrap(), one);
        let three = interner.intern(REVISION_ONE, test_shape(3)).unwrap();
        assert_eq!(interner.resolve(two), None);
        (
            vec![one, two, three],
            interner.stats(),
            interner.resident_shapes_for_test(),
        )
    }

    assert_eq!(run(), run());
}

#[test]
fn retained_state_is_bounded_over_unbounded_execution_length() {
    let mut interner = StructuralInterner::with_entry_budget(4);
    for key in 0..100_000 {
        interner.intern(REVISION_ONE, test_shape(key)).unwrap();
        assert!(interner.live_entries() <= 4);
        assert!(interner.retained_bytes() <= interner.budget_bytes());
    }

    assert_eq!(interner.live_entries(), 4);
    assert_eq!(interner.allocated_slots(), 4);
    assert_eq!(
        interner.stats().peak_retained_bytes,
        interner.retained_bytes()
    );
}

#[test]
fn interned_effect_programs_store_only_compact_shape_handles() {
    let (_state, delta) = materialization_fixture();
    let mut interner = StructuralInterner::with_entry_budget(64);
    let first = lower_shadow_effects_with_interner(&delta, &mut interner, REVISION_ONE).unwrap();
    let second = lower_shadow_effects_with_interner(&delta, &mut interner, REVISION_ONE).unwrap();

    assert_eq!(first.declarations, second.declarations);
    assert_eq!(first.declarations.len(), first.effects.len());
    assert_eq!(std::mem::size_of::<ShapeHandle>(), 16);
    assert!(std::mem::size_of::<ShapeHandle>() < std::mem::size_of::<EffectDeclaration>());
    assert!(interner.stats().hits >= u64::try_from(first.effects.len()).unwrap());
    for handle in &first.declarations {
        assert!(matches!(
            interner.resolve(*handle),
            Some(StructuralShape::EffectDeclaration(_))
        ));
    }
}

#[test]
fn independent_validator_rejects_a_shape_handle_from_a_stale_revision() {
    let (state, delta) = materialization_fixture();
    let mut interner = StructuralInterner::with_entry_budget(64);
    let program = lower_shadow_effects_with_interner(&delta, &mut interner, REVISION_ONE).unwrap();
    interner
        .intern(REVISION_TWO, test_shape(99))
        .expect("revision change must be representable");

    let error = validate_shadow_effects_with_interner(&state, &delta, &program, &interner)
        .unwrap_err()
        .to_string();
    assert!(error.contains("stale interned effect shape"), "{error}");
}

#[test]
#[ignore = "release-only same-build expanded-versus-interned declaration ablation"]
fn same_release_declaration_ablation_removes_structural_cloning() {
    use std::{hint::black_box, time::Instant};

    let (_state, delta) = resource_lifecycle_fixture();
    let program = lower_shadow_effects(&delta).unwrap();
    let iterations = 100_000_usize;

    let allocation_before = crate::test_allocator::snapshot();
    let expanded_started = Instant::now();
    for _ in 0..iterations {
        let expanded = program
            .effects
            .iter()
            .enumerate()
            .map(|(index, effect)| {
                EffectDeclaration::lower(
                    EffectInstructionId::new(index).unwrap(),
                    effect,
                    index
                        .checked_sub(1)
                        .map(|predecessor| EffectInstructionId::new(predecessor).unwrap()),
                )
            })
            .collect::<Vec<_>>();
        black_box(expanded);
    }
    let expanded_ns = expanded_started.elapsed().as_nanos();
    let expanded_allocation = crate::test_allocator::snapshot().delta_since(allocation_before);

    let mut interner = StructuralInterner::with_entry_budget(64);
    for (index, effect) in program.effects.iter().enumerate() {
        interner
            .intern(
                REVISION_ONE,
                StructuralShape::EffectDeclaration(EffectDeclarationShape::lower(
                    effect,
                    index != 0,
                )),
            )
            .unwrap();
    }
    let allocation_before = crate::test_allocator::snapshot();
    let interned_started = Instant::now();
    for _ in 0..iterations {
        let handles = program
            .effects
            .iter()
            .enumerate()
            .map(|(index, effect)| {
                interner
                    .intern(
                        REVISION_ONE,
                        StructuralShape::EffectDeclaration(EffectDeclarationShape::lower(
                            effect,
                            index != 0,
                        )),
                    )
                    .unwrap()
            })
            .collect::<Vec<_>>();
        black_box(handles);
    }
    let interned_ns = interned_started.elapsed().as_nanos();
    let interned_allocation = crate::test_allocator::snapshot().delta_since(allocation_before);

    assert!(
        interned_allocation.allocation_calls * 10 < expanded_allocation.allocation_calls,
        "expanded={expanded_allocation:?} interned={interned_allocation:?}"
    );
    assert!(
        interned_allocation.allocated_bytes * 10 < expanded_allocation.allocated_bytes,
        "expanded={expanded_allocation:?} interned={interned_allocation:?}"
    );
    assert_eq!(interner.live_entries(), program.effects.len());
    println!(
        "effect_declaration_ablation iterations={iterations} effects_per_program={} expanded_ns={expanded_ns} interned_ns={interned_ns} expanded_allocated_bytes={} interned_allocated_bytes={} expanded_allocation_calls={} interned_allocation_calls={} expanded_inline_bytes_per_effect={} interned_inline_bytes_per_effect={} interner_retained_bytes={}",
        program.effects.len(),
        expanded_allocation.allocated_bytes,
        interned_allocation.allocated_bytes,
        expanded_allocation.allocation_calls,
        interned_allocation.allocation_calls,
        std::mem::size_of::<EffectDeclaration>(),
        std::mem::size_of::<ShapeHandle>(),
        interner.retained_bytes(),
    );
}
