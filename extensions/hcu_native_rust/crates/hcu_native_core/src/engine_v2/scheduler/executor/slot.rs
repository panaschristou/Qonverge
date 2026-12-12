use smallvec::SmallVec;

pub(crate) const INLINE_SLOT_IDS: usize = 4;

/// Compact, generation-checked address into one dense scheduler store.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct SlotId {
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

impl SlotId {
    pub(crate) const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

/// Arbitrary-cardinality slot operands with the common case stored inline.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct SlotIdList {
    slots: SmallVec<[SlotId; INLINE_SLOT_IDS]>,
}

impl SlotIdList {
    pub(crate) fn push(&mut self, slot: SlotId) {
        self.slots.push(slot);
    }

    pub(crate) fn len(&self) -> usize {
        self.slots.len()
    }

    pub(crate) fn as_slice(&self) -> &[SlotId] {
        self.slots.as_slice()
    }

    pub(crate) fn spilled(&self) -> bool {
        self.slots.spilled()
    }
}
