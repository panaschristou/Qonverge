use smallvec::SmallVec;

use super::{InstanceId, JobId};

#[derive(Debug)]
pub(super) struct QecReadyJobBucket {
    job: JobId,
    instances: SmallVec<[InstanceId; 4]>,
}

/// Reusable exact QEC-ready index for one admission epoch.
///
/// The ordered bucket vector preserves arbitrary job cardinality and binary
/// lookup while retaining its high-water storage across epoch rebuilds.
/// Small per-job populations remain inline; larger populations spill exactly
/// as required and retain that capacity while the job stays live.
#[derive(Debug, Default)]
pub(super) struct QecReadyByJob {
    pub(super) buckets: Vec<QecReadyJobBucket>,
    active: usize,
}

impl QecReadyByJob {
    pub(super) fn begin_rebuild(&mut self) {
        for bucket in &mut self.buckets {
            bucket.instances.clear();
        }
        self.active = 0;
    }

    pub(super) fn push(&mut self, job: JobId, instance: InstanceId) {
        match self
            .buckets
            .get(..self.active)
            .expect("active QEC-ready bucket prefix is bounded")
            .binary_search_by_key(&job, |bucket| bucket.job)
        {
            Ok(index) => self.buckets[index].instances.push(instance),
            Err(index) => {
                if self.active == self.buckets.len() {
                    self.buckets.push(QecReadyJobBucket {
                        job,
                        instances: SmallVec::new(),
                    });
                } else {
                    self.buckets[self.active].job = job;
                    debug_assert!(self.buckets[self.active].instances.is_empty());
                }
                self.buckets[index..=self.active].rotate_right(1);
                self.buckets[index].instances.push(instance);
                self.active += 1;
            }
        }
    }

    pub(super) fn finish_rebuild(&mut self) {
        debug_assert!(self.buckets[..self.active]
            .iter()
            .all(|bucket| !bucket.instances.is_empty()));
        debug_assert!(self.buckets[self.active..]
            .iter()
            .all(|bucket| bucket.instances.is_empty()));
    }

    pub(super) fn get(&self, job: &JobId) -> Option<&[InstanceId]> {
        self.buckets
            .get(..self.active)?
            .binary_search_by_key(job, |bucket| bucket.job)
            .ok()
            .map(|index| self.buckets[index].instances.as_slice())
    }

    pub(super) fn get_mut(&mut self, job: &JobId) -> Option<&mut SmallVec<[InstanceId; 4]>> {
        let index = self
            .buckets
            .get(..self.active)?
            .binary_search_by_key(job, |bucket| bucket.job)
            .ok()?;
        Some(&mut self.buckets[index].instances)
    }

    pub(super) fn remove(&mut self, job: &JobId) {
        if let Ok(index) = self
            .buckets
            .get(..self.active)
            .expect("active QEC-ready bucket prefix is bounded")
            .binary_search_by_key(job, |bucket| bucket.job)
        {
            let last = self
                .active
                .checked_sub(1)
                .expect("located QEC-ready bucket implies a nonempty active prefix");
            self.buckets[index].instances.clear();
            self.buckets[index..=last].rotate_left(1);
            self.active = last;
        }
    }
}
