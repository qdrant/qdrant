use common::types::PointOffsetType;
use serde_json::Value;

use crate::common::operation_error::OperationResult;
use crate::common::utils::MultiValue;

/// Values of a formula variable for a point.
///
/// Returns an error if a read fails, rather than reporting the point as having
/// no values: the scorer would otherwise fall back to the variable's default.
pub type VariableRetrieverFn<'a> =
    Box<dyn Fn(PointOffsetType) -> OperationResult<MultiValue<Value>> + 'a>;
