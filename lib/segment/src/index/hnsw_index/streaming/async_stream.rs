//! Asynchronous [`EntryStream`]: the thread is free while reads are in flight.

use std::future::Future;
use std::pin::Pin;

use common::ext::aligned_vec::ACow;
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::UniversalReadAsync;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use tokio::sync::Semaphore;

use super::entry_stream::{EntryCallback, EntryStream};
use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::graph_links::{EntryRequest, GraphLinksFile};

type ReadFuture<'a, U> =
    Pin<Box<dyn Future<Output = (U, OperationResult<(EntryRequest, ACow<'a>)>)> + 'a>>;

/// [`EntryStream`] over [`UniversalReadAsync::read_bytes_async`] futures,
/// awaited in completion order.
pub struct AsyncLinksStream<'a, S: UniversalReadAsync + 'a, U> {
    links: &'a GraphLinksFile<S>,
    reads: FuturesUnordered<ReadFuture<'a, U>>,
    /// Shared cap on reads in flight, across all searches using it. Without a
    /// cap, many concurrent async searches can flood the object-store client.
    inflight_limit: Option<&'a Semaphore>,
}

impl<'a, S: UniversalReadAsync + 'a, U> AsyncLinksStream<'a, S, U> {
    pub fn new(links: &'a GraphLinksFile<S>, inflight_limit: Option<&'a Semaphore>) -> Self {
        Self {
            links,
            reads: FuturesUnordered::new(),
            inflight_limit,
        }
    }
}

impl<'a, S: UniversalReadAsync + 'a, U: 'a> EntryStream<U> for AsyncLinksStream<'a, S, U> {
    fn schedule(
        &mut self,
        user_data: U,
        point_id: PointOffsetType,
        level: usize,
    ) -> OperationResult<()> {
        let links = self.links;
        let limit = self.inflight_limit;
        self.reads.push(Box::pin(async move {
            let _permit = match limit {
                Some(limit) => Some(limit.acquire().await.expect("semaphore is never closed")),
                None => None,
            };
            let read = async {
                // Async lookup: a blocking read here would stall the executor.
                let request = links.entry_request_async(point_id, level).await?;
                let data = links
                    .file()
                    .read_bytes_async(request.range.clone(), Random, request.align)
                    .await?;
                OperationResult::Ok((request, data))
            };
            (user_data, read.await)
        }));
        Ok(())
    }

    fn in_flight(&self) -> usize {
        self.reads.len()
    }

    async fn wait_with_vectors<R>(
        &mut self,
        callback: impl EntryCallback<U, R>,
    ) -> OperationResult<Option<R>> {
        let Some((user_data, result)) = self.reads.next().await else {
            return Ok(None);
        };
        let (request, data) = result?;
        let (base_vector, links, link_vectors) = self.links.parse_entry(&data, &request);
        callback(user_data, base_vector, links, link_vectors).map(Some)
    }
}
