use parking_lot::{Condvar, Mutex};

/// The sub-tasks of one per-segment operation (e.g. the vector groups of a batch search), run
/// under the read guard that the operation's thread, the owner, holds on the segment.
///
/// The owner must not hand the tasks to rayon and wait for them: a waiting rayon thread runs
/// other work of the pool in the meantime, and any work that read-locks a segment can block
/// behind a writer that is itself waiting for the owner's guard, a deadlock. So the tasks are
/// claimed from a queue instead:
///
/// - the owner runs [`Self::work`] itself, so every task runs even if no other thread is free;
/// - helpers, spawned on the pool, run [`Self::work`] too, each under a read guard of its own
///   that it got without waiting: one that finds a task left takes it, one that comes too late
///   returns at once;
/// - the owner then blocks in [`Self::finish`] until the helpers have returned the tasks they
///   took. It waits for tasks that are running, never for one that needs a thread or a lock,
///   and takes on no other work while it holds its guard.
pub(super) struct PinnedTasks<S, R> {
    /// What the owner prepared for the tasks under its guard.
    shared: S,
    queue: Mutex<Queue<R>>,
    /// Signalled when the last running task of the helpers is done.
    helpers_idle: Condvar,
}

struct Queue<R> {
    /// The next task to claim: tasks before it are running or done.
    next: usize,
    /// Tasks claimed and not finished yet.
    running: usize,
    /// Result of each finished task, by task index.
    results: Vec<Option<R>>,
}

/// A claimed task. Counts as running until dropped, also when the task panics, so that the
/// owner is never left waiting for it.
struct Claim<'a, S, R> {
    tasks: &'a PinnedTasks<S, R>,
    index: usize,
}

impl<S, R> PinnedTasks<S, R> {
    pub(super) fn new(task_count: usize, shared: S) -> Self {
        Self {
            shared,
            queue: Mutex::new(Queue {
                next: 0,
                running: 0,
                results: std::iter::repeat_with(|| None).take(task_count).collect(),
            }),
            helpers_idle: Condvar::new(),
        }
    }

    /// Run unclaimed tasks, `run(shared, task index)`, until none is left.
    pub(super) fn work(&self, run: impl Fn(&S, usize) -> R) {
        while let Some(claim) = self.claim() {
            let result = run(&self.shared, claim.index);
            claim.done(result);
        }
    }

    /// Stop handing out tasks: the ones not claimed yet will not run.
    pub(super) fn close(&self) {
        let mut queue = self.queue.lock();
        queue.next = queue.results.len();
    }

    /// For the owner, after its own [`Self::work`]: wait for the tasks the helpers are still
    /// running, then take the results, in task order. `None` for a task that did not run to
    /// its end: it panicked, or the queue was closed before it was claimed.
    pub(super) fn finish(&self) -> Vec<Option<R>> {
        let mut queue = self.queue.lock();
        debug_assert_eq!(queue.next, queue.results.len(), "tasks left unclaimed");
        // Nothing is left to claim, so `running` only goes down from here.
        self.helpers_idle
            .wait_while(&mut queue, |queue| queue.running > 0);
        std::mem::take(&mut queue.results)
    }

    fn claim(&self) -> Option<Claim<'_, S, R>> {
        let mut queue = self.queue.lock();
        if queue.next >= queue.results.len() {
            return None;
        }
        let index = queue.next;
        queue.next += 1;
        queue.running += 1;
        Some(Claim { tasks: self, index })
    }
}

impl<S, R> Claim<'_, S, R> {
    fn done(self, result: R) {
        self.tasks.queue.lock().results[self.index] = Some(result);
        // Dropped here: the task no longer counts as running
    }
}

impl<S, R> Drop for Claim<'_, S, R> {
    fn drop(&mut self) {
        let mut queue = self.tasks.queue.lock();
        queue.running -= 1;
        if queue.running == 0 {
            self.tasks.helpers_idle.notify_all();
        }
    }
}
