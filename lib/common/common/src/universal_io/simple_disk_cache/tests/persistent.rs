use super::*;
use crate::universal_io::simple_disk_cache::config::MirrorMode;
use crate::universal_io::simple_disk_cache::fs::DiskCacheFsOpenExtra;
use crate::universal_io::simple_disk_cache::meta;
use crate::universal_io::{OpenExtra, UniversalReadFsAsync};

#[derive(Clone, Copy, Debug)]
enum OpenPath {
    Sync,
    Async,
}

impl Scenario {
    fn persistent(n_bytes: usize) -> Self {
        let mut scn = Scenario::new(n_bytes);
        let remote_dir = scn.remote_path.parent().unwrap().to_path_buf();
        let local_dir = scn.config.local_dir().to_path_buf();
        scn.config = Arc::new(
            DiskCacheConfig::new(remote_dir, local_dir)
                .unwrap()
                .with_mirror_mode(MirrorMode::Persistent),
        );
        scn
    }

    fn meta_path(&self) -> PathBuf {
        meta::meta_path(&self.local_path_base())
    }

    fn open_kept(&self, populate: Populate, etag: &str, path: OpenPath) -> DiskCache<MmapFile> {
        let options = OpenOptions {
            writeable: false,
            populate,
            need_sequential: false,
            advice: AdviceSetting::Global,
        };
        let extra = DiskCacheFsOpenExtra::default()
            .with_known_len(self.data.len() as u64)
            .with_known_etag(Some(etag.to_string()));
        let fs = self.fs::<MmapFile>();
        match path {
            OpenPath::Sync => fs.open(&self.remote_path, options, extra).unwrap(),
            OpenPath::Async => {
                futures::executor::block_on(fs.open_async(self.remote_path.clone(), options, extra))
                    .unwrap()
            }
        }
    }

    /// Rewrite the remote in place, so a block served with the old bytes
    /// provably came from the local mirror.
    fn rewrite_remote(&mut self) {
        let rewritten = self.data.iter().map(|byte| byte.wrapping_add(1)).collect();
        fs::write(&self.remote_path, &rewritten).unwrap();
        self.data = rewritten;
    }
}

fn read_block(cache: &DiskCache<MmapFile>, block: u64) -> Vec<u8> {
    let range = ReadRange::new(block * BLOCK_SIZE as u64, BLOCK_SIZE as u64);
    cache.read::<_, u8>(range, Sequential).unwrap().to_vec()
}

#[test]
fn kept_mirror_serves_its_blocks_after_reopen() {
    let _scope = ambient::test_guard();
    for path in [OpenPath::Sync, OpenPath::Async] {
        for populate in [Populate::No, Populate::PreferBackground] {
            let mut scn = Scenario::persistent(BLOCK_SIZE * 3);
            let original_block = scn.data[..BLOCK_SIZE].to_vec();

            let first = scn.open_kept(populate, "v1", path);
            assert_eq!(read_block(&first, 0), original_block);
            let first_path = first.local_path.clone();
            drop(first);
            assert!(first_path.exists());

            scn.rewrite_remote();
            let second = scn.open_kept(populate, "v1", path);
            assert_eq!(second.local_path, first_path);
            assert!(!scn.meta_path().exists());
            assert_eq!(read_block(&second, 0), original_block);
        }
    }
}

#[test]
fn kept_mirror_is_dropped_when_the_etag_differs() {
    let _scope = ambient::test_guard();
    for path in [OpenPath::Sync, OpenPath::Async] {
        let mut scn = Scenario::persistent(BLOCK_SIZE * 3);

        let first = scn.open_kept(Populate::No, "v1", path);
        read_block(&first, 0);
        let first_path = first.local_path.clone();
        drop(first);

        scn.rewrite_remote();
        let second = scn.open_kept(Populate::No, "v2", path);
        assert!(!first_path.exists(), "the mismatched mirror is deleted");
        assert_ne!(second.local_path, first_path);
        assert_eq!(read_block(&second, 0), scn.data[..BLOCK_SIZE]);
    }
}

#[test]
fn partial_prefill_completes_a_kept_mirror() {
    let _scope = ambient::test_guard();
    for path in [OpenPath::Sync, OpenPath::Async] {
        let mut scn = Scenario::persistent(BLOCK_SIZE * 3);
        let original_block = scn.data[..BLOCK_SIZE].to_vec();

        let first = scn.open_kept(Populate::No, "v1", path);
        read_block(&first, 0);
        drop(first);

        scn.rewrite_remote();
        let partial = Populate::Partial(ReadRange::new(0, 2 * BLOCK_SIZE as u64));
        let second = scn.open_kept(partial, "v1", path);
        assert_eq!(read_block(&second, 0), original_block);
        assert_eq!(read_block(&second, 1), scn.data[BLOCK_SIZE..2 * BLOCK_SIZE]);
    }
}

/// A live-reload opens a fresh handle while the old one still serves. Whichever
/// drops first leaves its meta; the other one finds it there and removes its mirror.
#[test]
fn second_live_instance_gets_its_own_mirror() {
    let _scope = ambient::test_guard();
    let scn = Scenario::persistent(BLOCK_SIZE * 2);

    let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&first, 0);
    let second = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    assert_ne!(first.local_path, second.local_path);

    let (first_path, second_path) = (first.local_path.clone(), second.local_path.clone());
    read_block(&second, 0);
    drop(second);
    assert!(second_path.exists());
    assert!(scn.meta_path().exists());
    assert_eq!(read_block(&first, 1), scn.data[BLOCK_SIZE..]);

    drop(first);
    assert!(!first_path.exists(), "a meta was already there");
    let third = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    assert_eq!(third.local_path, second_path);
}

/// Two persistent configs on one `local_dir` never share a mirror.
#[test]
fn second_persistent_config_on_the_dir_keeps_its_own_mirrors() {
    let _scope = ambient::test_guard();
    let mut scn = Scenario::persistent(BLOCK_SIZE * 2);

    let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&first, 0);

    let remote_dir = scn.remote_path.parent().unwrap().to_path_buf();
    let local_dir = scn.config.local_dir().to_path_buf();
    scn.config = Arc::new(
        DiskCacheConfig::new(remote_dir, local_dir)
            .unwrap()
            .with_mirror_mode(MirrorMode::Persistent),
    );
    let second = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&second, 0);

    assert_eq!(read_block(&first, 0), scn.data[..BLOCK_SIZE]);
    assert_ne!(second.local_path, first.local_path);
}

#[test]
fn mirror_is_removed_when_the_etag_moved_while_open() {
    let _scope = ambient::test_guard();
    let scn = Scenario::persistent(BLOCK_SIZE * 2);

    let cache = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&cache, 0);
    cache.set_etag(Some("v2".to_string()));
    let path = cache.local_path.clone();
    drop(cache);

    assert!(!path.exists());
    assert!(!scn.meta_path().exists());
}

#[test]
fn whole_prefill_keeps_the_blocks_of_a_partial_mirror() {
    let _scope = ambient::test_guard();
    for path in [OpenPath::Sync, OpenPath::Async] {
        for populate in [Populate::Blocking, Populate::PreferBackground] {
            let mut scn = Scenario::persistent(BLOCK_SIZE * 4);
            let block = |data: &[u8], block: usize| {
                data[block * BLOCK_SIZE..(block + 1) * BLOCK_SIZE].to_vec()
            };
            let (original_0, original_2) = (block(&scn.data, 0), block(&scn.data, 2));

            let first = scn.open_kept(Populate::No, "v1", path);
            read_block(&first, 0);
            read_block(&first, 2);
            drop(first);

            scn.rewrite_remote();
            let second = scn.open_kept(populate, "v1", path);
            assert_eq!(read_block(&second, 0), original_0);
            assert_eq!(read_block(&second, 1), block(&scn.data, 1));
            assert_eq!(read_block(&second, 2), original_2, "{path:?} {populate:?}");
            assert_eq!(read_block(&second, 3), block(&scn.data, 3));
        }
    }
}

#[test]
fn an_undecodable_meta_gives_a_fresh_mirror() {
    let _scope = ambient::test_guard();
    let mut scn = Scenario::persistent(BLOCK_SIZE * 2);

    let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&first, 0);
    let first_path = first.local_path.clone();
    drop(first);
    fs::write(scn.meta_path(), b"not a meta").unwrap();

    scn.rewrite_remote();
    let second = scn.open_kept(Populate::Blocking, "v1", OpenPath::Sync);
    assert_ne!(second.local_path, first_path);
    assert!(!scn.meta_path().exists());
    assert_eq!(read_block(&second, 0), scn.data[..BLOCK_SIZE]);
}

/// Mirror names are random, so a restarted process cannot regenerate the name
/// of a mirror a meta still names.
#[test]
fn mirror_names_are_random_suffixes_of_the_base() {
    let _scope = ambient::test_guard();
    let scn = Scenario::persistent(BLOCK_SIZE);
    let base = scn.local_path_base();
    let base_name = base.file_name().unwrap().to_str().unwrap();

    let cache = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    let name = cache.local_path.file_name().unwrap().to_str().unwrap();
    let suffix = name
        .strip_prefix(base_name)
        .unwrap()
        .strip_prefix('.')
        .unwrap();
    assert!(
        crate::universal_io::simple_disk_cache::fs::is_random_suffix(suffix),
        "{name}"
    );
    assert_eq!(cache.local_path.parent(), base.parent());
}
