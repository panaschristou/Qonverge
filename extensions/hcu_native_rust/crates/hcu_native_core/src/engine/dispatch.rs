use crate::engine::resource_state::QueuedTask;

pub fn remove_queued(queue: &mut Vec<QueuedTask>, idx: usize) -> QueuedTask {
    queue.remove(idx)
}
