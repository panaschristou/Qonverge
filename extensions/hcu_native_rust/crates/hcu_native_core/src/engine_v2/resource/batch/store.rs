use super::{
    Allocation, AllocationId, Arc, BTreeMap, BTreeSet, BatchEligibilityAuthority,
    BatchMemberStatus, BatchMemberView, CohortId, EngineV2Error, Tick, WorkAmount,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2::resource) struct BatchMemberRecord {
    pub(in crate::engine_v2::resource) allocation: Allocation,
    pub(in crate::engine_v2::resource) compatibility: CohortId,
    pub(in crate::engine_v2::resource) enqueued_at: Tick,
    pub(in crate::engine_v2::resource) work: WorkAmount,
    pub(in crate::engine_v2::resource) status: BatchMemberStatus,
}

impl BatchMemberRecord {
    pub(in crate::engine_v2::resource) fn view(&self) -> BatchMemberView {
        BatchMemberView {
            allocation: self.allocation.id,
            instance: self.allocation.instance,
            compatibility: self.compatibility,
            enqueued_at: self.enqueued_at,
            work: self.work,
        }
    }
}

#[derive(Debug)]
pub(in crate::engine_v2::resource) struct BatchRecordStore {
    pub(super) records: BTreeMap<AllocationId, BatchMemberRecord>,
    pub(super) queued_groups: BTreeMap<CohortId, BTreeSet<AllocationId>>,
    pub(super) capacity_groups: BTreeSet<(AllocationId, CohortId)>,
    pub(super) head_arrivals: BTreeSet<(Tick, AllocationId, CohortId)>,
    pub(super) position_tree: BTreeMap<u128, usize>,
    pub(super) ready_count: usize,
    pub(super) max_size: usize,
    pub(super) frontier: Arc<()>,
}

impl Clone for BatchRecordStore {
    fn clone(&self) -> Self {
        Self {
            records: self.records.clone(),
            queued_groups: self.queued_groups.clone(),
            capacity_groups: self.capacity_groups.clone(),
            head_arrivals: self.head_arrivals.clone(),
            position_tree: self.position_tree.clone(),
            ready_count: self.ready_count,
            max_size: self.max_size,
            frontier: Arc::new(()),
        }
    }
}

impl BatchRecordStore {
    const POSITION_LIMIT: u128 = 1_u128 << 64;

    pub(super) fn new(max_size: usize) -> Self {
        Self {
            records: BTreeMap::new(),
            queued_groups: BTreeMap::new(),
            capacity_groups: BTreeSet::new(),
            head_arrivals: BTreeSet::new(),
            position_tree: BTreeMap::new(),
            ready_count: 0,
            max_size,
            frontier: Arc::new(()),
        }
    }

    pub(in crate::engine_v2::resource) fn get(
        &self,
        allocation: &AllocationId,
    ) -> Option<&BatchMemberRecord> {
        self.records.get(allocation)
    }

    #[cfg(test)]
    pub(in crate::engine_v2::resource) fn get_mut(
        &mut self,
        allocation: &AllocationId,
    ) -> Option<&mut BatchMemberRecord> {
        self.records.get_mut(allocation)
    }

    pub(in crate::engine_v2::resource) fn contains_key(&self, allocation: &AllocationId) -> bool {
        self.records.contains_key(allocation)
    }

    pub(in crate::engine_v2::resource) fn len(&self) -> usize {
        self.records.len()
    }

    pub(in crate::engine_v2::resource) fn iter(
        &self,
    ) -> std::collections::btree_map::Iter<'_, AllocationId, BatchMemberRecord> {
        self.records.iter()
    }

    #[cfg(test)]
    pub(in crate::engine_v2::resource) fn keys(
        &self,
    ) -> std::collections::btree_map::Keys<'_, AllocationId, BatchMemberRecord> {
        self.records.keys()
    }

    pub(in crate::engine_v2::resource) fn values(
        &self,
    ) -> std::collections::btree_map::Values<'_, AllocationId, BatchMemberRecord> {
        self.records.values()
    }

    pub(in crate::engine_v2::resource) fn queued_group(
        &self,
        compatibility: CohortId,
    ) -> Option<&BTreeSet<AllocationId>> {
        self.queued_groups.get(&compatibility)
    }

    pub(super) fn capacity_groups(&self) -> impl Iterator<Item = (AllocationId, CohortId)> + '_ {
        self.capacity_groups.iter().copied()
    }

    pub(super) fn head_arrivals(
        &self,
    ) -> impl Iterator<Item = (Tick, AllocationId, CohortId)> + '_ {
        self.head_arrivals.iter().copied()
    }

    pub(super) fn ready_count(&self) -> usize {
        self.ready_count
    }

    pub(super) fn authority(
        &self,
        compatibility: CohortId,
        eligible_count: usize,
    ) -> Result<BatchEligibilityAuthority, EngineV2Error> {
        Ok(BatchEligibilityAuthority {
            frontier: Arc::clone(&self.frontier),
            compatibility,
            eligible_count: u64::try_from(eligible_count)
                .map_err(|_| EngineV2Error::IdentityOverflow("batch eligible count"))?,
        })
    }

    pub(super) fn has_authority(&self, authority: &BatchEligibilityAuthority) -> bool {
        Arc::ptr_eq(&self.frontier, &authority.frontier)
    }

    pub(super) fn queued_position(&self, allocation: AllocationId) -> Option<usize> {
        self.records
            .get(&allocation)
            .is_some_and(|record| record.status == BatchMemberStatus::Queued)
            .then(|| self.position_prefix(allocation.0 as u128))
    }

    pub(in crate::engine_v2::resource) fn insert(
        &mut self,
        allocation: AllocationId,
        record: BatchMemberRecord,
    ) -> Option<BatchMemberRecord> {
        let previous = self.records.get(&allocation).cloned();
        if let Some(before) = previous.as_ref() {
            self.remove_from_indexes(before);
        }
        let replaced = self.records.insert(allocation, record.clone());
        self.add_to_indexes(&record);
        if previous.as_ref() != Some(&record)
            && (previous
                .as_ref()
                .is_some_and(|before| before.status == BatchMemberStatus::Queued)
                || record.status == BatchMemberStatus::Queued)
        {
            self.frontier = Arc::new(());
        }
        replaced
    }

    pub(in crate::engine_v2::resource) fn remove(
        &mut self,
        allocation: &AllocationId,
    ) -> Option<BatchMemberRecord> {
        let record = self.records.get(allocation).cloned()?;
        self.remove_from_indexes(&record);
        let removed = self.records.remove(allocation);
        if record.status == BatchMemberStatus::Queued {
            self.frontier = Arc::new(());
        }
        removed
    }

    pub(in crate::engine_v2::resource) fn set(
        &mut self,
        allocation: AllocationId,
        record: Option<BatchMemberRecord>,
    ) {
        match record {
            Some(record) => {
                self.insert(allocation, record);
            }
            None => {
                self.remove(&allocation);
            }
        }
    }

    pub(super) fn remove_group_summary(&mut self, compatibility: CohortId) {
        let Some(group) = self.queued_groups.get(&compatibility) else {
            return;
        };
        let Some(head) = group.first().copied() else {
            return;
        };
        if group.len() >= self.max_size {
            self.capacity_groups.remove(&(head, compatibility));
        }
        if let Some(record) = self.records.get(&head) {
            self.head_arrivals
                .remove(&(record.enqueued_at, head, compatibility));
        }
    }

    pub(super) fn add_group_summary(&mut self, compatibility: CohortId) {
        let Some(group) = self.queued_groups.get(&compatibility) else {
            return;
        };
        let Some(head) = group.first().copied() else {
            return;
        };
        if group.len() >= self.max_size {
            self.capacity_groups.insert((head, compatibility));
        }
        if let Some(record) = self.records.get(&head) {
            self.head_arrivals
                .insert((record.enqueued_at, head, compatibility));
        }
    }

    pub(super) fn add_to_indexes(&mut self, record: &BatchMemberRecord) {
        if record.status == BatchMemberStatus::Ready {
            self.ready_count += 1;
            return;
        }
        let compatibility = record.compatibility;
        self.remove_group_summary(compatibility);
        self.queued_groups
            .entry(compatibility)
            .or_default()
            .insert(record.allocation.id);
        self.add_group_summary(compatibility);
        self.update_position(record.allocation.id, true);
    }

    pub(super) fn remove_from_indexes(&mut self, record: &BatchMemberRecord) {
        if record.status == BatchMemberStatus::Ready {
            self.ready_count -= 1;
            return;
        }
        let compatibility = record.compatibility;
        self.remove_group_summary(compatibility);
        if let Some(group) = self.queued_groups.get_mut(&compatibility) {
            group.remove(&record.allocation.id);
            if group.is_empty() {
                self.queued_groups.remove(&compatibility);
            }
        }
        self.add_group_summary(compatibility);
        self.update_position(record.allocation.id, false);
    }

    pub(super) fn update_position(&mut self, allocation: AllocationId, inserted: bool) {
        let mut position = u128::from(allocation.0) + 1;
        loop {
            let count = self.position_tree.entry(position).or_default();
            if inserted {
                *count += 1;
            } else {
                *count -= 1;
            }
            if *count == 0 {
                self.position_tree.remove(&position);
            }
            if position == Self::POSITION_LIMIT {
                break;
            }
            position += position & position.wrapping_neg();
        }
    }

    pub(super) fn position_prefix(&self, mut position: u128) -> usize {
        let mut count = 0usize;
        while position > 0 {
            count += self.position_tree.get(&position).copied().unwrap_or(0);
            position -= position & position.wrapping_neg();
        }
        count
    }

    pub(super) fn validate_indexes(&self) -> Result<(), EngineV2Error> {
        let mut expected = Self::new(self.max_size);
        for (allocation, record) in &self.records {
            expected.insert(*allocation, record.clone());
        }
        if self.queued_groups != expected.queued_groups
            || self.capacity_groups != expected.capacity_groups
            || self.head_arrivals != expected.head_arrivals
            || self.position_tree != expected.position_tree
            || self.ready_count != expected.ready_count
        {
            return Err(EngineV2Error::ModelValidation(format!(
                "batch record indexes diverge: ready {} expected {}, queued groups {:?} expected {:?}",
                self.ready_count,
                expected.ready_count,
                self.queued_groups,
                expected.queued_groups
            )));
        }
        Ok(())
    }
}

impl<'a> IntoIterator for &'a BatchRecordStore {
    type Item = (&'a AllocationId, &'a BatchMemberRecord);
    type IntoIter = std::collections::btree_map::Iter<'a, AllocationId, BatchMemberRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.records.iter()
    }
}

impl std::ops::Deref for BatchRecordStore {
    type Target = BTreeMap<AllocationId, BatchMemberRecord>;

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}
