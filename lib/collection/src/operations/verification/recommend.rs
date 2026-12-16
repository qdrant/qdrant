use segment::types::Filter;

use super::{ReadScope, StrictModeVerification};
use crate::operations::types::{RecommendGroupsRequestInternal, RecommendRequestInternal};

impl StrictModeVerification for RecommendRequestInternal {
    fn query_limit(&self) -> Option<usize> {
        Some(self.limit)
    }

    fn indexed_filter_read(&self) -> Option<&Filter> {
        self.filter.as_ref()
    }

    fn indexed_filter_write(&self) -> Option<&Filter> {
        None
    }

    fn read_scope(&self) -> ReadScope<'_> {
        ReadScope::Filtered(self.filter.as_ref())
    }

    fn request_exact(&self) -> Option<bool> {
        None
    }

    fn request_search_params(&self) -> Option<&segment::types::SearchParams> {
        self.params.as_ref()
    }
}

impl StrictModeVerification for RecommendGroupsRequestInternal {
    fn query_limit(&self) -> Option<usize> {
        Some(
            (self.group_request.limit as usize)
                .saturating_mul(self.group_request.group_size as usize),
        )
    }

    fn indexed_filter_read(&self) -> Option<&Filter> {
        self.filter.as_ref()
    }

    fn indexed_filter_write(&self) -> Option<&Filter> {
        None
    }

    fn read_scope(&self) -> ReadScope<'_> {
        ReadScope::Filtered(self.filter.as_ref())
    }

    fn request_exact(&self) -> Option<bool> {
        None
    }

    fn request_search_params(&self) -> Option<&segment::types::SearchParams> {
        self.params.as_ref()
    }
}
