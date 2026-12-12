use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};

static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static DEALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static ALLOCATION_CALLS: AtomicU64 = AtomicU64::new(0);
static DEALLOCATION_CALLS: AtomicU64 = AtomicU64::new(0);

struct CountingSystemAllocator;

#[global_allocator]
static GLOBAL_ALLOCATOR: CountingSystemAllocator = CountingSystemAllocator;

unsafe impl GlobalAlloc for CountingSystemAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            record_allocation(layout.size());
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            record_allocation(layout.size());
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
        record_deallocation(layout.size());
    }

    unsafe fn realloc(&self, pointer: *mut u8, old: Layout, new_size: usize) -> *mut u8 {
        let replacement = unsafe { System.realloc(pointer, old, new_size) };
        if !replacement.is_null() {
            record_deallocation(old.size());
            record_allocation(new_size);
        }
        replacement
    }
}

fn record_allocation(bytes: usize) {
    ALLOCATED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    ALLOCATION_CALLS.fetch_add(1, Ordering::Relaxed);
}

fn record_deallocation(bytes: usize) {
    DEALLOCATED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    DEALLOCATION_CALLS.fetch_add(1, Ordering::Relaxed);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub(crate) struct AllocationSnapshot {
    pub allocated_bytes: u64,
    pub deallocated_bytes: u64,
    pub allocation_calls: u64,
    pub deallocation_calls: u64,
}

impl AllocationSnapshot {
    pub(crate) fn delta_since(self, before: Self) -> Self {
        Self {
            allocated_bytes: self.allocated_bytes - before.allocated_bytes,
            deallocated_bytes: self.deallocated_bytes - before.deallocated_bytes,
            allocation_calls: self.allocation_calls - before.allocation_calls,
            deallocation_calls: self.deallocation_calls - before.deallocation_calls,
        }
    }

    pub(crate) fn live_bytes(self) -> i128 {
        i128::from(self.allocated_bytes) - i128::from(self.deallocated_bytes)
    }
}

pub(crate) fn snapshot() -> AllocationSnapshot {
    AllocationSnapshot {
        allocated_bytes: ALLOCATED_BYTES.load(Ordering::Relaxed),
        deallocated_bytes: DEALLOCATED_BYTES.load(Ordering::Relaxed),
        allocation_calls: ALLOCATION_CALLS.load(Ordering::Relaxed),
        deallocation_calls: DEALLOCATION_CALLS.load(Ordering::Relaxed),
    }
}

#[test]
fn snapshot_tracks_system_allocations_and_deallocations() {
    let before = snapshot();
    let allocation = vec![0_u8; 4096];
    std::hint::black_box(&allocation);
    let during = snapshot().delta_since(before);
    assert!(during.allocated_bytes >= 4096);
    assert!(during.allocation_calls >= 1);

    drop(allocation);
    let after = snapshot().delta_since(before);
    assert!(after.deallocated_bytes >= 4096);
    assert!(after.deallocation_calls >= 1);
}

#[test]
fn allocation_snapshot_has_stable_integer_json() {
    let snapshot = AllocationSnapshot {
        allocated_bytes: 40,
        deallocated_bytes: 16,
        allocation_calls: 3,
        deallocation_calls: 1,
    };

    assert_eq!(
        serde_json::to_string(&snapshot).unwrap(),
        r#"{"allocated_bytes":40,"deallocated_bytes":16,"allocation_calls":3,"deallocation_calls":1}"#,
    );
    assert_eq!(snapshot.live_bytes(), 24);
}
