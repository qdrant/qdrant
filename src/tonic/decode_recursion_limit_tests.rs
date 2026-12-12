//! Requests on the gRPC API are decoded by prost, which rejects messages nested more than 100
//! levels deep. `Filter`, `PrefetchQuery` and `Expression` can nest themselves. Without that
//! limit, a request of a few KB overflows the stack of the thread decoding it, which aborts the
//! process. See GHSA-h4mh-v26f-h4x8.
//!
//! prost's `no-recursion-limit` feature removes the limit, and Cargo's feature unification enables
//! it for every crate on the same prost version as soon as one dependency asks for it. `pprof_util`
//! 0.8.2 does (see its pin in the root `Cargo.toml`). These tests are in the `qdrant` crate so that
//! they are built with the dependencies of the server binary, and fail when one of them removes
//! the limit again.

use api::grpc::qdrant::{QueryPoints, ScrollPoints};
use prost::Message;
use prost::encoding::{WireType, encode_key, encode_varint};

/// Far past what prost accepts, and deep enough to overflow a worker thread without its limit.
const DEPTH: usize = 1000;

/// Protobuf bytes of nested length-delimited fields, outermost field number first.
///
/// Built from the inside out without recursion, so any depth is safe to construct.
fn nested_fields(fields: impl DoubleEndedIterator<Item = u32>) -> Vec<u8> {
    let mut message = Vec::new();
    for field in fields.rev() {
        let mut outer = Vec::with_capacity(message.len() + 8);
        encode_key(field, WireType::LengthDelimited, &mut outer);
        encode_varint(message.len() as u64, &mut outer);
        outer.extend_from_slice(&message);
        message = outer;
    }
    message
}

/// `ScrollPoints.filter`, then `Filter.must` and `Condition.filter` repeated `depth` times.
fn nested_filter(depth: usize) -> Vec<u8> {
    nested_fields(std::iter::once(2).chain(std::iter::repeat_n([2, 4], depth).flatten()))
}

/// `QueryPoints.prefetch`, then `PrefetchQuery.prefetch` repeated `depth` times.
fn nested_prefetch(depth: usize) -> Vec<u8> {
    nested_fields(std::iter::once(2).chain(std::iter::repeat_n(1, depth)))
}

/// `QueryPoints.query`, `Query.formula` and `Formula.expression`, then `Expression.neg` repeated
/// `depth` times.
fn nested_expression(depth: usize) -> Vec<u8> {
    nested_fields([3, 8, 1].into_iter().chain(std::iter::repeat_n(10, depth)))
}

/// Decode `bytes` as `M` on a thread with a large stack.
///
/// Without the recursion limit, decoding succeeds there instead of aborting the test process, and
/// the caller's assertion reports the problem. The decoded message is dropped on that thread too,
/// because dropping it recurses just as deep.
fn decode<M: Message + Default>(bytes: Vec<u8>) -> Result<(), prost::DecodeError> {
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || M::decode(bytes.as_slice()).map(drop))
        .expect("failed to spawn decode thread")
        .join()
        .expect("decode thread panicked")
}

fn assert_depth_limited<M: Message + Default>(nested: fn(usize) -> Vec<u8>) {
    decode::<M>(nested(3)).expect("shallow message must decode");

    let err = decode::<M>(nested(DEPTH)).expect_err(
        "a message nested 1000 levels deep decoded: prost's recursion limit is off, some \
         dependency enables prost's `no-recursion-limit` feature, see GHSA-h4mh-v26f-h4x8",
    );
    assert!(
        err.to_string().contains("recursion limit reached"),
        "unexpected decode error: {err}",
    );
}

#[test]
fn nested_filter_is_rejected_while_decoding() {
    assert_depth_limited::<ScrollPoints>(nested_filter);
}

#[test]
fn nested_prefetch_is_rejected_while_decoding() {
    assert_depth_limited::<QueryPoints>(nested_prefetch);
}

#[test]
fn nested_expression_is_rejected_while_decoding() {
    assert_depth_limited::<QueryPoints>(nested_expression);
}
