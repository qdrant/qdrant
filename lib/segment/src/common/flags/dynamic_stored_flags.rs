use std::borrow::Cow;
use std::cmp::max;
use std::fmt;
use std::path::{Path, PathBuf};

use common::bitvec::BitSlice;
use common::mmap::AdviceSetting;
use common::stored_bitslice::StoredBitSlice;
use common::types::PointOffsetType;
use common::universal_io::{
    OpenOptions, Populate, ReadRange, StoredStruct, UniversalReadFs, UniversalWrite,
    UniversalWriteFs,
};
use fs_err as fs;

use crate::common::Flusher;
use crate::common::operation_error::{OperationError, OperationResult};

#[cfg(debug_assertions)]
const MINIMAL_MMAP_SIZE: usize = 128; // 128 bytes -> 1024 flags
#[cfg(not(debug_assertions))]
const MINIMAL_MMAP_SIZE: usize = 1024 * 1024; // 1Mb

pub(super) const FLAGS_FILE: &str = "flags_a.dat";
pub(super) const FLAGS_FILE_LEGACY: &str = "flags_b.dat";

pub(super) const STATUS_FILE_NAME: &str = "status.dat";

pub(super) fn status_file(directory: &Path) -> PathBuf {
    directory.join(STATUS_FILE_NAME)
}

#[derive(Debug, Copy, Clone, bytemuck::Pod, bytemuck::Zeroable)]
#[repr(C)]
pub struct DynamicFlagsStatus {
    /// Amount of flags (bits)
    len: usize,

    /// Should be 0 in the current version.  Old versions used it to indicate which flags file
    /// (flags_a.dat or flags_b.dat) is currently in use.
    current_file_id: usize,
}

impl DynamicFlagsStatus {
    /// Number of logical flags (bits) stored.
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Mutable persisted bitslice. This uses no buffering for updates.
///
/// For buffered variants, check
/// - [`RoaringFlags`][1] - with a RoaringBitmap for reads
/// - [`BitvecFlags`][2] - with a BitVec for reads
/// - [`BufferedDynamicFlags`][3] - no reads, only buffered persistence
///
/// [1]: super::roaring_flags::RoaringFlags
/// [2]: super::bitvec_flags::BitvecFlags
/// [3]: super::buffered_dynamic_flags::BufferedDynamicFlags
pub struct DynamicStoredFlags<S> {
    /// On-disk BitSlice for flags
    flags: StoredBitSlice<S>,
    status: StoredStruct<S, DynamicFlagsStatus>,
    directory: PathBuf,
}

impl<S: fmt::Debug> fmt::Debug for DynamicStoredFlags<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            flags,
            status,
            directory,
        } = self;
        f.debug_struct("DynamicStoredFlags")
            .field("flags", flags)
            .field("status", status)
            .field("directory", directory)
            .finish()
    }
}

/// Based on the number of flags determines the size in bytes for the storage file.
fn file_size_for(num_flags: usize) -> usize {
    let number_of_bytes = num_flags.div_ceil(u8::BITS as usize);

    max(MINIMAL_MMAP_SIZE, number_of_bytes.next_power_of_two())
}

impl<S> DynamicStoredFlags<S>
where
    S: UniversalWrite + Send + 'static,
{
    pub fn len(&self) -> usize {
        self.status.len
    }

    pub fn is_empty(&self) -> bool {
        self.status.len == 0
    }

    fn ensure_status_file(fs: &S::Fs, directory: &Path) -> OperationResult<PathBuf> {
        let status_file = status_file(directory);
        if !fs.exists(&status_file)? {
            let length = std::mem::size_of::<DynamicFlagsStatus>();
            fs.create(&status_file, length)?;
        }
        Ok(status_file)
    }

    pub fn open(fs: &S::Fs, directory: &Path, populate: Populate) -> OperationResult<Self> {
        fs.create_dir(directory)?;
        let status_path = Self::ensure_status_file(fs, directory)?;

        let mut status: StoredStruct<S, DynamicFlagsStatus> = StoredStruct::open(
            fs,
            &status_path,
            OpenOptions {
                writeable: true,
                need_sequential: false,
                populate: Populate::No,
                advice: AdviceSetting::Global,
            },
            Default::default(),
        )?;

        if status.current_file_id != 0 {
            // Migrate byte by byte: it seems possible to leave fs_err
            fs::copy(
                directory.join(FLAGS_FILE_LEGACY),
                directory.join(FLAGS_FILE),
            )?;
            status.current_file_id = 0;
            status.flusher()()?;
        }

        // The flags file is grown before `len` is raised, and flushed before the status, so it
        // always holds at least `len` bits. A larger `len` comes from a corrupt or crafted status
        // file, and opening with it would grow the flags file to fit. Lower it to what the file
        // holds: bits past the end of the file read as `false` either way.
        let file_bits = Self::flags_file_bits(directory)?;
        if status.len > file_bits {
            log::warn!(
                "Flags length {} in {} exceeds the {file_bits} bits in the flags file, lowering it",
                status.len,
                status_path.display(),
            );
            status.len = file_bits;
        }

        // Only the first `len` bits are ever read, the rest of the file is spare capacity
        let len_bytes = status.len.div_ceil(u64::BITS as usize) * size_of::<u64>();
        let populate = match populate {
            Populate::No | Populate::Auto | Populate::Partial(_) => populate,
            Populate::Blocking | Populate::PreferBackground if len_bytes == 0 => Populate::No,
            Populate::Blocking | Populate::PreferBackground => {
                Populate::Partial(ReadRange::new(0, len_bytes as u64))
            }
        };

        // Open storage
        let flags = Self::open_storage(fs, status.len, directory, populate)?;
        Ok(Self {
            flags,
            status,
            directory: directory.to_owned(),
        })
    }

    /// Number of bits the flags file currently holds, zero if it does not exist.
    fn flags_file_bits(directory: &Path) -> OperationResult<usize> {
        let bytes = match fs::metadata(directory.join(FLAGS_FILE)) {
            Ok(metadata) => metadata.len(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
            Err(err) => return Err(OperationError::from(err)),
        };
        // Saturate rather than fail: this is only used as an upper bound on `len`. If the file
        // holds more bits than a `usize` can count (only possible on 32-bit targets), every `len`
        // fits in it, and `usize::MAX` makes sure a valid `len` is never lowered.
        Ok(usize::try_from(bytes)
            .unwrap_or(usize::MAX)
            .saturating_mul(u8::BITS as usize))
    }

    fn open_storage(
        fs: &S::Fs,
        num_flags: usize,
        directory: &Path,
        populate: Populate,
    ) -> OperationResult<StoredBitSlice<S>> {
        let capacity_bytes = file_size_for(num_flags);
        let path = directory.join(FLAGS_FILE);

        fs.create(&path, capacity_bytes)?;

        let options = OpenOptions {
            writeable: true,
            need_sequential: false,
            populate,
            advice: AdviceSetting::Global,
        };
        let flags = StoredBitSlice::open(fs, &path, options, Default::default())?;
        Ok(flags)
    }

    /// Set the length of the vector to the given value.
    /// If the vector is grown, the new elements will be set to `false`.
    ///
    /// NOTE: capacity can be up to 2x the current length.
    ///
    /// Errors if the vector is shrunk.
    pub fn set_len(&mut self, fs: &S::Fs, new_len: usize) -> OperationResult<()> {
        debug_assert!(new_len >= self.status.len);
        if new_len == self.status.len {
            return Ok(());
        }

        if new_len < self.status.len {
            return Err(OperationError::service_error(format!(
                "Cannot shrink the mmap flags from {} to {new_len}",
                self.status.len,
            )));
        }

        // Capacity can be up to 2x the current length
        let current_capacity = usize::try_from(self.flags.bit_len()).expect("bit_len fits usize");

        if new_len > current_capacity {
            // Flush the current mmaps before resizing
            self.flags.flusher()()?;

            // Don't read the whole file on resize
            let populate = Populate::No;
            // TODO(uio): consider using UniversalRead::live_reload
            let flags = Self::open_storage(fs, new_len, &self.directory, populate)?;

            // Swap operation. It is important this section is not interrupted by errors.
            self.flags = flags;
        }

        self.status.len = new_len;
        Ok(())
    }

    pub fn get(&self, index: usize) -> OperationResult<bool> {
        if index >= self.status.len {
            return Ok(false);
        }
        Ok(self.flags.get_bit(index as u64)?.unwrap_or(false))
    }

    /// Count number of set flags
    pub fn count_flags(&self) -> OperationResult<usize> {
        // Take a bitslice of our set length, count ones in it
        // This uses bit-indexing, returning a new bitslice, extra bits within capacity are not counted
        let bits = self.flags.read_all()?;
        Ok(bits
            .get(..self.status.len)
            .map(|s| s.count_ones())
            .unwrap_or(0))
    }

    /// Set the `true` value of the flag at the given index.
    /// Ignore the call if the index is out of bounds.
    ///
    /// Returns previous value of the flag.
    #[cfg(any(test, feature = "testing"))]
    pub fn set(&mut self, index: usize, value: bool) -> OperationResult<bool> {
        debug_assert!(index < self.status.len);
        if index >= self.status.len {
            return Ok(false);
        }
        Ok(self.flags.replace_bit(index as u64, value)?)
    }

    pub fn set_ascending_bits(
        &mut self,
        updates: impl IntoIterator<Item = (u64, bool)>,
    ) -> OperationResult<()> {
        Ok(self.flags.set_ascending_bits_batch(updates)?)
    }

    pub fn flusher(&self) -> Flusher {
        Box::new({
            let flags_flusher = self.flags.flusher();
            let status_flusher = self.status.flusher();
            move || {
                flags_flusher()?;
                status_flusher()?;
                Ok(())
            }
        })
    }

    pub fn get_bitslice(&self) -> OperationResult<Cow<'_, BitSlice>> {
        // Take subslice with actual length, bitslice may be larger due to extra allocated capacity
        // See `file_size_for`
        let len = self.len();
        Ok(match self.flags.read_all()? {
            Cow::Borrowed(bitslice) => Cow::Borrowed(&bitslice[..len]),
            Cow::Owned(mut bitvec) => {
                bitvec.truncate(len);
                Cow::Owned(bitvec)
            }
        })
    }

    // no immutable files, everything is mutable
    pub fn files(&self) -> Vec<PathBuf> {
        vec![
            status_file(&self.directory),
            self.directory.join(FLAGS_FILE),
        ]
    }

    /// Iterate over all "true" flags
    pub fn iter_trues(&self) -> OperationResult<impl Iterator<Item = PointOffsetType> + '_> {
        // Only scan up to `len`: capacity past it is always cleared, and can be much
        // larger (at least `MINIMAL_MMAP_SIZE`), so scanning it faults in zero pages.
        Ok(self
            .flags
            .iter_ones_up_to(self.len() as u64)?
            .map(|i| i as PointOffsetType))
    }

    /// Populate all pages in the mmap.
    /// Block until all pages are populated.
    pub fn populate(&self) -> OperationResult<()> {
        self.flags.populate()?;
        Ok(())
    }

    /// Drop disk cache.
    pub fn clear_cache(&self) -> OperationResult<()> {
        let Self {
            flags,
            status: _,
            directory: _,
        } = self;
        flags.clear_ram_cache()?;
        Ok(())
    }
}

#[allow(clippy::default_constructed_unit_structs)]
#[duplicate::duplicate_item(
    tests_mod       S               Fs              cfg_predicate;
    [tests_mmap]    [MmapFile]      [MmapFs]        [cfg(all())];
    [tests_uring]   [IoUringFile]   [IoUringFs]     [cfg(target_os = "linux")];
)]
#[cfg_predicate]
#[cfg(test)]
mod tests_mod {
    use std::iter;

    #[cfg_predicate]
    use common::universal_io::{Fs, S};
    use rand::prelude::StdRng;
    use rand::{RngExt, SeedableRng};
    use tempfile::Builder;

    use super::*;

    #[test]
    fn test_bitflags_saving() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
        let num_flags = 5000;
        let mut rng = StdRng::seed_from_u64(42);

        let random_flags: Vec<bool> = iter::repeat_with(|| rng.random()).take(num_flags).collect();

        {
            let mut dynamic_flags =
                DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::No).unwrap();
            dynamic_flags.set_len(&Fs::default(), num_flags).unwrap();
            random_flags
                .iter()
                .enumerate()
                .filter(|(_, flag)| **flag)
                .for_each(|(i, _)| assert!(!dynamic_flags.set(i, true).unwrap()));

            dynamic_flags
                .set_len(&Fs::default(), num_flags * 2)
                .unwrap();
            random_flags
                .iter()
                .enumerate()
                .filter(|(_, flag)| !*flag)
                .for_each(|(i, _)| assert!(!dynamic_flags.set(num_flags + i, true).unwrap()));

            dynamic_flags.flusher()().unwrap();
        }

        {
            let dynamic_flags =
                DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::Blocking)
                    .unwrap();
            assert_eq!(dynamic_flags.status.len, num_flags * 2);
            for (i, flag) in random_flags.iter().enumerate() {
                assert_eq!(dynamic_flags.get(i).unwrap(), *flag);
                assert_eq!(dynamic_flags.get(num_flags + i).unwrap(), !*flag);
            }
        }
    }

    #[test]
    fn test_bitflags_counting() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
        let num_flags = 5003; // Prime number, not byte aligned
        let mut rng = StdRng::seed_from_u64(42);

        // Create randomized dynamic mmap flags to test counting
        let mut dynamic_flags =
            DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::Blocking).unwrap();
        dynamic_flags.set_len(&Fs::default(), num_flags).unwrap();
        let random_flags: Vec<bool> = iter::repeat_with(|| rng.random()).take(num_flags).collect();
        random_flags
            .iter()
            .enumerate()
            .filter(|(_, flag)| **flag)
            .for_each(|(i, _)| assert!(!dynamic_flags.set(i, true).unwrap()));
        dynamic_flags.flusher()().unwrap();

        // Test count flags method
        let count = dynamic_flags.count_flags().unwrap();

        // Compare against manually counting every flag
        let mut manual_count = 0;
        for i in 0..num_flags {
            if dynamic_flags.get(i).unwrap() {
                manual_count += 1;
            }
        }

        assert_eq!(count, manual_count);
    }

    /// Overwrite the length in the status file, as a crafted snapshot could.
    fn write_status_len(directory: &Path, len: usize) {
        let status = DynamicFlagsStatus {
            len,
            current_file_id: 0,
        };
        fs::write(status_file(directory), bytemuck::bytes_of(&status)).unwrap();
    }

    #[test]
    fn test_status_len_past_flags_file_is_lowered() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
        let flags_path = dir.path().join(FLAGS_FILE);
        let num_flags = 5000;
        let set_flags = [0, 1, 4096, num_flags - 1];

        {
            let mut dynamic_flags =
                DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::No).unwrap();
            dynamic_flags.set_len(&Fs::default(), num_flags).unwrap();
            for &i in &set_flags {
                dynamic_flags.set(i, true).unwrap();
            }
            dynamic_flags.flusher()().unwrap();
        }

        let file_bytes = fs::metadata(&flags_path).unwrap().len() as usize;
        let file_bits = file_bytes * u8::BITS as usize;
        assert!(file_bits >= num_flags);

        write_status_len(dir.path(), 1 << 40);

        let dynamic_flags =
            DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::Blocking).unwrap();
        assert_eq!(dynamic_flags.len(), file_bits);
        assert_eq!(
            fs::metadata(&flags_path).unwrap().len() as usize,
            file_bytes,
            "flags file must not grow",
        );
        assert_eq!(dynamic_flags.count_flags().unwrap(), set_flags.len());
        assert_eq!(
            dynamic_flags.iter_trues().unwrap().collect::<Vec<_>>(),
            set_flags.map(|i| i as PointOffsetType),
        );
        dynamic_flags.flusher()().unwrap();
        drop(dynamic_flags);

        // The lowered length is persisted
        let dynamic_flags =
            DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::No).unwrap();
        assert_eq!(dynamic_flags.len(), file_bits);
    }

    #[test]
    fn test_status_len_without_flags_file_is_lowered() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
        write_status_len(dir.path(), 1 << 40);

        let dynamic_flags =
            DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::Blocking).unwrap();
        assert_eq!(dynamic_flags.len(), 0);
        assert_eq!(
            fs::metadata(dir.path().join(FLAGS_FILE)).unwrap().len() as usize,
            MINIMAL_MMAP_SIZE,
        );
    }

    #[test]
    fn test_capacity() {
        assert_eq!(file_size_for(0), 128);
        assert_eq!(file_size_for(1), 128);
        assert_eq!(file_size_for(1023), 128);
        assert_eq!(file_size_for(1024), 128);
        assert_eq!(file_size_for(1025), 256);
        assert_eq!(file_size_for(10000), 2048);
    }

    #[test]
    fn test_legacy_file_migration() {
        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
        let num_flags = 1000;
        let mut rng = StdRng::seed_from_u64(42);

        let random_flags: Vec<bool> = iter::repeat_with(|| rng.random()).take(num_flags).collect();

        {
            let mut dynamic_flags =
                DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::No).unwrap();
            dynamic_flags.set_len(&Fs::default(), num_flags).unwrap();
            random_flags
                .iter()
                .enumerate()
                .filter(|(_, flag)| **flag)
                .for_each(|(i, _)| assert!(!dynamic_flags.set(i, true).unwrap()));
            dynamic_flags.flusher()().unwrap();

            // Rewind to the legacy two-file layout: the current file becomes
            // the legacy file, and the status points at it.
            fs::rename(
                dir.path().join(FLAGS_FILE),
                dir.path().join(FLAGS_FILE_LEGACY),
            )
            .unwrap();
            assert!(!fs::exists(dir.path().join(FLAGS_FILE)).unwrap());
            assert!(fs::exists(dir.path().join(FLAGS_FILE_LEGACY)).unwrap());
            dynamic_flags.status.current_file_id = 1;
            dynamic_flags.status.flusher()().unwrap();
        }

        // Reopening migrates: the legacy file is copied over the current file,
        // and the status points at the current file again.
        {
            let dynamic_flags =
                DynamicStoredFlags::<S>::open(&Fs::default(), dir.path(), Populate::No).unwrap();
            assert!(fs::exists(dir.path().join(FLAGS_FILE)).unwrap());
            assert_eq!(dynamic_flags.status.current_file_id, 0);
            assert_eq!(dynamic_flags.status.len, num_flags);
            for (i, flag) in random_flags.iter().enumerate() {
                assert_eq!(dynamic_flags.get(i).unwrap(), *flag);
            }
        }
    }
}
