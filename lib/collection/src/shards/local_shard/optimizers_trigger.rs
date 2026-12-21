use std::sync::Arc;

use arc_swap::ArcSwap;
use tokio::sync::mpsc::Sender;

use crate::update_handler::UpdateSignal;

/// Triggers the shard's optimizers when dropped, through whichever update sender is current then.
///
/// The update sender is replaced when the update workers restart (e.g. WAL truncation), and the
/// old channel's receiver is dropped. Loading the sender at drop time, not at creation, makes
/// sure the trigger reaches the running workers.
pub(super) struct TriggerOptimizersOnDrop {
    update_sender: Arc<ArcSwap<Sender<UpdateSignal>>>,
}

impl TriggerOptimizersOnDrop {
    pub(super) fn new(update_sender: Arc<ArcSwap<Sender<UpdateSignal>>>) -> Self {
        Self { update_sender }
    }
}

impl Drop for TriggerOptimizersOnDrop {
    fn drop(&mut self) {
        // Errors are acceptable, see `LocalShard::trigger_optimizers`
        let _ = self.update_sender.load().try_send(UpdateSignal::Nop);
    }
}
