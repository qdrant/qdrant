//! Operands without their storage's type, so the kernels compile once per element type and
//! [`Combine`](crate::Combine) instead of once per storage, up to 45 KB each.

use std::sync::Mutex;

use common::types::PointOffsetType;

use crate::combine::{Aux, CombineDispatch};
use crate::operands::{KernelElem, MatrixOperands};

/// What the kernels take from the storage: called once per matrix call or per batch of vectors,
/// never per pair, so the dynamic dispatch costs nothing that can be measured.
trait Source<E: KernelElem>: Sync {
    fn param(&self) -> E::Param<'_>;

    fn decode_batch(
        &self,
        ids: &[PointOffsetType],
        out: &mut [E],
        aux: &mut [Aux],
    ) -> Result<(), DecodeFailed>;
}

/// [`MatrixOperands::decode_batch`] failed, with the error kept in [`KeepError`].
pub(crate) struct DecodeFailed;

/// Operands that keep their error instead of returning it, so its type doesn't reach the kernels.
struct KeepError<'a, F: MatrixOperands> {
    operands: &'a F,
    error: Mutex<Option<F::Error>>,
}

impl<F: MatrixOperands> Source<F::Elem> for KeepError<'_, F> {
    fn param(&self) -> <F::Elem as KernelElem>::Param<'_> {
        self.operands.param()
    }

    fn decode_batch(
        &self,
        ids: &[PointOffsetType],
        out: &mut [F::Elem],
        aux: &mut [Aux],
    ) -> Result<(), DecodeFailed> {
        self.operands.decode_batch(ids, out, aux).map_err(|error| {
            *self.error.lock().expect("not poisoned") = Some(error);
            DecodeFailed
        })
    }
}

/// See the module.
pub(crate) struct ErasedOperands<'a, E, C> {
    source: &'a dyn Source<E>,
    depth: usize,
    combine: C,
}

/// Calls `f`, a kernel, with `operands` erased.
pub(crate) fn with_erased<F: MatrixOperands>(
    operands: &F,
    f: impl FnOnce(&ErasedOperands<'_, F::Elem, F::Combine>) -> Result<(), DecodeFailed>,
) -> Result<(), F::Error> {
    let source = KeepError {
        operands,
        error: Mutex::new(None),
    };
    let result = f(&ErasedOperands {
        source: &source,
        depth: operands.depth(),
        combine: operands.combine(),
    });
    result.map_err(|DecodeFailed| {
        let error = source.error.into_inner().expect("not poisoned");
        error.expect("kept by the failed decode")
    })
}

impl<E: KernelElem, C: CombineDispatch> MatrixOperands for ErasedOperands<'_, E, C> {
    type Elem = E;
    type Combine = C;
    type Error = DecodeFailed;

    fn depth(&self) -> usize {
        self.depth
    }

    fn combine(&self) -> C {
        self.combine
    }

    fn param(&self) -> E::Param<'_> {
        self.source.param()
    }

    fn decode_batch(
        &self,
        ids: &[PointOffsetType],
        out: &mut [E],
        aux: &mut [Aux],
    ) -> Result<(), DecodeFailed> {
        self.source.decode_batch(ids, out, aux)
    }
}
