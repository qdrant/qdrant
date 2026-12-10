//! Completion-order readers of graph link entries (with inline vectors).

use std::collections::VecDeque;

use common::bitpacking_links::PackedLinksIterator;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::{ReadPipeline, UniversalRead, UserData};

use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::graph_links::{EntryRequest, GraphLinksFile};

/// Callback receiving a parsed entry: user data, base vector (level 0 only),
/// links, and link vectors.
pub trait EntryCallback<U, R>:
    FnOnce(U, &[u8], PackedLinksIterator<'_>, std::slice::ChunksExact<'_, u8>) -> OperationResult<R>
{
}

impl<U, R, F> EntryCallback<U, R> for F where
    F: FnOnce(
        U,
        &[u8],
        PackedLinksIterator<'_>,
        std::slice::ChunksExact<'_, u8>,
    ) -> OperationResult<R>
{
}

/// Reader of link entries: reads are scheduled one by one, and their results
/// are consumed in completion order.
#[allow(async_fn_in_trait)] // Only used with concrete types in this crate.
pub trait EntryStream<U> {
    /// Schedule reading the entry of `point_id` at `level`.
    fn schedule(
        &mut self,
        user_data: U,
        point_id: PointOffsetType,
        level: usize,
    ) -> OperationResult<()>;

    /// Number of scheduled reads not consumed yet.
    fn in_flight(&self) -> usize;

    /// Wait for any scheduled read and pass it to `callback`.
    /// Returns `None` if nothing is in flight.
    async fn wait_with_vectors<R>(
        &mut self,
        callback: impl EntryCallback<U, R>,
    ) -> OperationResult<Option<R>>;
}

/// Synchronous [`EntryStream`] over [`UniversalRead::ReadPipeline`]: waiting
/// blocks the calling thread.
pub struct LinksStream<'a, S: UniversalRead + 'a, U: UserData> {
    links: &'a GraphLinksFile<S>,
    pipeline: S::ReadPipeline<'a, (U, EntryRequest)>,
    /// Reads not yet accepted by the pipeline (its queue may be short).
    backlog: VecDeque<(U, PointOffsetType, usize)>,
    in_flight: usize,
}

impl<'a, S: UniversalRead + 'a, U: UserData> LinksStream<'a, S, U> {
    pub fn new(links: &'a GraphLinksFile<S>) -> OperationResult<Self> {
        Ok(Self {
            links,
            pipeline: S::ReadPipeline::new()?,
            backlog: VecDeque::new(),
            in_flight: 0,
        })
    }

    /// Hand backlog reads over to the pipeline while it accepts them.
    fn flush(&mut self) -> OperationResult<()> {
        while self.pipeline.can_schedule()
            && let Some((user_data, point_id, level)) = self.backlog.pop_front()
        {
            let request = self.links.entry_request(point_id, level)?;
            let (range, align) = (request.range.clone(), request.align);
            self.pipeline.schedule::<Random>(
                (user_data, request),
                self.links.file(),
                range,
                align,
            )?;
        }
        Ok(())
    }
}

impl<'a, S: UniversalRead + 'a, U: UserData> EntryStream<U> for LinksStream<'a, S, U> {
    fn schedule(
        &mut self,
        user_data: U,
        point_id: PointOffsetType,
        level: usize,
    ) -> OperationResult<()> {
        self.backlog.push_back((user_data, point_id, level));
        self.in_flight += 1;
        self.flush()
    }

    fn in_flight(&self) -> usize {
        self.in_flight
    }

    async fn wait_with_vectors<R>(
        &mut self,
        callback: impl EntryCallback<U, R>,
    ) -> OperationResult<Option<R>> {
        self.flush()?;
        let Some(((user_data, request), data)) = self.pipeline.wait()? else {
            debug_assert!(self.backlog.is_empty());
            return Ok(None);
        };
        self.in_flight -= 1;
        let (base_vector, links, link_vectors) = self.links.parse_entry(&data, &request);
        callback(user_data, base_vector, links, link_vectors).map(Some)
    }
}
