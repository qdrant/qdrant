//! Reads of several files at once.

use std::borrow::Cow;
use std::ops::Range;

use common::ext::aligned_vec::ACow;
use common::generic_consts::AccessPattern;
use common::universal_io::{ReadPipeline as _, UniversalIoError, UniversalRead, UserData};

use super::plan::BYTES_PER_READ;
use crate::common::operation_error::OperationResult;

/// Bytes of a file to read.
pub(in super::super) struct FileRead<'a, S, U> {
    pub(in super::super) file: &'a S,
    pub(in super::super) bytes: Range<u64>,
    /// Of the elements in the bytes.
    pub(in super::super) align: usize,
    pub(in super::super) user_data: U,
}

/// Makes all `reads` together, and passes what each has read to `f` in any order.
pub(in super::super) fn read_files<'a, S: UniversalRead + 'a, U: UserData, P: AccessPattern>(
    reads: impl IntoIterator<Item = FileRead<'a, S, U>>,
    _access_pattern: P,
    mut f: impl FnMut(U, ACow<'a>) -> OperationResult<()>,
) -> OperationResult<()> {
    let mut pipeline = S::ReadPipeline::<'a, U>::new()?;
    let mut reads = reads.into_iter();
    loop {
        while pipeline.can_schedule()
            && let Some(read) = reads.next()
        {
            let FileRead {
                file,
                bytes,
                align,
                user_data,
            } = read;
            pipeline.schedule::<P>(user_data, file, bytes, align)?;
        }
        let Some((user_data, data)) = pipeline.wait()? else {
            return Ok(());
        };
        f(user_data, data)?;
    }
}

/// The elements in what a [`FileRead`] has read.
pub(in super::super) fn elements<T: bytemuck::Pod>(
    bytes: ACow<'_>,
) -> OperationResult<Cow<'_, [T]>> {
    Ok(bytes
        .try_cast_bytemuck()
        .map_err(UniversalIoError::BytemuckCast)?)
}

/// Reads neighboring ranges of `bytes`, which are ascending, at once if that is cheaper than two
/// requests. Returns what to read, and for each range the place of the read it is in.
pub(in super::super) fn merge_reads(
    bytes: impl IntoIterator<Item = Range<u64>>,
) -> (Vec<Range<u64>>, Vec<usize>) {
    let mut reads: Vec<Range<u64>> = Vec::new();
    let places = bytes
        .into_iter()
        .map(|range| {
            match reads.last_mut() {
                Some(read) if range.start <= read.end + BYTES_PER_READ => {
                    read.end = read.end.max(range.end);
                }
                Some(_) | None => reads.push(range),
            }
            reads.len() - 1
        })
        .collect();
    (reads, places)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn near_ranges_are_one_read() {
        let far = BYTES_PER_READ + 1;
        let (reads, places) = merge_reads([0..10, 10..20, 1_000..1_001, far + 1_001..far + 1_002]);
        assert_eq!(reads, [0..1_001, far + 1_001..far + 1_002]);
        assert_eq!(places, [0, 0, 0, 1]);
        assert_eq!(merge_reads([]), (vec![], vec![]));
    }
}
