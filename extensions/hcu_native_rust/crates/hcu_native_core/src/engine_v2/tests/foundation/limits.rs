use std::{
    cell::Cell,
    mem::size_of,
    panic::{catch_unwind, AssertUnwindSafe},
};

use super::{ConstructionContext, ConstructionMetrics, MaterializationLimits};
use crate::engine_v2::{ConstructionLimitKind, EngineV2Error};

#[derive(Debug)]
struct DropProbe<'a> {
    index: usize,
    drops: &'a [Cell<u64>],
}

impl Drop for DropProbe<'_> {
    fn drop(&mut self) {
        self.drops[self.index].set(self.drops[self.index].get() + 1);
    }
}

struct PanicAfterTwo<'a> {
    next: usize,
    drops: &'a [Cell<u64>],
}

impl<'a> Iterator for PanicAfterTwo<'a> {
    type Item = DropProbe<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next == 2 {
            panic!("intentional iterator panic");
        }
        let index = self.next;
        self.next += 1;
        Some(DropProbe {
            index,
            drops: self.drops,
        })
    }
}

fn constrained_limits() -> MaterializationLimits {
    MaterializationLimits {
        max_execution_path_depth: 1,
        max_structural_atoms: 2,
        max_signature_bytes_per_component: 64,
        max_temporary_bytes: 64,
        ..MaterializationLimits::default()
    }
}

#[test]
fn count_byte_and_depth_limits_fail_before_owned_allocation() {
    let limits = constrained_limits();
    let context = ConstructionContext::new(&limits).unwrap();

    let count = context
        .build_arc_slice_exact(3, [1_u32, 2, 3], 2, "counted values")
        .unwrap_err();
    assert!(matches!(
        count,
        EngineV2Error::ConstructionLimit {
            authority: "counted values",
            kind: ConstructionLimitKind::Count,
            requested: 3,
            limit: 2,
        }
    ));

    let depth = context
        .build_execution_path_slice_exact(2, [1_u32, 2], "execution path")
        .unwrap_err();
    assert!(matches!(
        depth,
        EngineV2Error::ConstructionLimit {
            authority: "execution path",
            kind: ConstructionLimitKind::Depth,
            requested: 2,
            limit: 1,
        }
    ));

    let byte_limits = MaterializationLimits {
        max_temporary_bytes: 2 * u64::try_from(size_of::<u32>()).unwrap() - 1,
        ..MaterializationLimits::default()
    };
    let byte_context = ConstructionContext::new(&byte_limits).unwrap();
    let bytes = byte_context
        .build_arc_slice_exact(2, [1_u32, 2], 2, "byte-limited values")
        .unwrap_err();
    assert!(matches!(
        bytes,
        EngineV2Error::ConstructionLimit {
            authority: "byte-limited values",
            kind: ConstructionLimitKind::TemporaryBytes,
            requested: 8,
            limit: 7,
        }
    ));

    assert_eq!(context.metrics(), ConstructionMetrics::default());
    assert_eq!(byte_context.metrics(), ConstructionMetrics::default());
}

#[test]
fn exact_slice_initialization_drops_its_prefix_and_releases_budget_on_panic() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let drops = [Cell::new(0), Cell::new(0)];

    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _ = context.build_arc_slice_exact(
            3,
            PanicAfterTwo {
                next: 0,
                drops: &drops,
            },
            3,
            "panic values",
        );
    }));

    assert!(panic.is_err());
    assert_eq!(drops[0].get(), 1);
    assert_eq!(drops[1].get(), 1);
    assert_eq!(context.metrics().temporary_bytes, 0);
    assert_eq!(context.metrics().allocation_attempts, 1);
}

#[test]
fn canonical_signature_sink_has_a_fixed_little_endian_vector() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();

    let signature = context
        .build_signature("fixed vector", |sink| {
            sink.write_bytes(b"SIG1")?;
            sink.write_u8(0xaa)?;
            sink.write_u16(0x0201)?;
            sink.write_u32(0x0605_0403)?;
            sink.write_u64(0x0e0d_0c0b_0a09_0807)?;
            sink.write_i64(-2)
        })
        .unwrap();

    assert_eq!(
        signature.as_ref(),
        &[
            b'S', b'I', b'G', b'1', 0xaa, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09,
            0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        ]
    );
}

#[test]
fn streaming_signature_verification_is_allocation_free() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let signature = context
        .build_signature("verified vector", |sink| sink.write_bytes(b"VERIFY"))
        .unwrap();
    let before = context.metrics();

    context
        .verify_signature(signature.as_ref(), "verified vector", |sink| {
            sink.write_bytes(b"VERIFY")
        })
        .unwrap();
    let mismatch = context
        .verify_signature(signature.as_ref(), "verified vector", |sink| {
            sink.write_bytes(b"VERIFX")
        })
        .unwrap_err();

    assert!(matches!(
        mismatch,
        EngineV2Error::SignatureMismatch { offset: 5, .. }
    ));
    assert_eq!(context.metrics(), before);
}
