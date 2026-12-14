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
                .with_mirror_mode(MirrorMode::Persistent)
                .unwrap(),
        );
        scn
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
        let rewritten = self
            .data
            .iter()
            .map(|byte| byte.wrapping_add(1))
            .collect::<Vec<_>>();
        // Not truncated: Windows refuses to truncate a file a live instance still maps.
        let mut remote = fs_err::OpenOptions::new()
            .write(true)
            .open(&self.remote_path)
            .unwrap();
        std::io::Write::write_all(&mut remote, &rewritten).unwrap();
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
            drop(first);

            scn.rewrite_remote();
            let second = scn.open_kept(populate, "v1", path);
            assert_eq!(second.local_path, scn.local_path_base());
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
        drop(first);

        scn.rewrite_remote();
        let second = scn.open_kept(Populate::No, "v2", path);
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

/// An upgrade opens a second handle of the same file while the first still serves.
#[test]
fn second_live_instance_shares_the_mirror() {
    let _scope = ambient::test_guard();
    for path in [OpenPath::Sync, OpenPath::Async] {
        for populate in [Populate::No, Populate::Blocking] {
            let mut scn = Scenario::persistent(BLOCK_SIZE * 3);
            let stable = scn.local_path_base();
            let original_block = scn.data[..BLOCK_SIZE].to_vec();

            let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
            read_block(&first, 0);
            scn.rewrite_remote();
            let second = scn.open_kept(populate, "v1", path);
            assert_eq!(second.local_path, stable, "{path:?} {populate:?}");
            assert_eq!(read_block(&second, 0), original_block);

            let fetched_by_second = read_block(&second, 1);
            scn.rewrite_remote();
            assert_eq!(read_block(&first, 1), fetched_by_second);

            drop(first);
            assert!(stable.exists());
            assert!(!meta::meta_path(&stable).exists());
            drop(second);
            assert!(meta::meta_path(&stable).exists());
        }
    }
}

#[test]
fn holders_of_different_lengths_share_one_mirror() {
    let _scope = ambient::test_guard();
    let mut scn = Scenario::persistent(BLOCK_SIZE * 2);
    let mut first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    let mut second = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    assert_eq!(second.local_path, first.local_path);

    scn.grow_remote(BLOCK_SIZE);
    drop(
        second
            .live_preload(scn.snapshot_file_info::<MmapFile>())
            .unwrap(),
    );
    let grown = scn.grow_remote(BLOCK_SIZE);
    first.live_reload().unwrap();
    // `second` applies the shorter length it staged before the last growth.
    second.live_reload().unwrap();
    assert_eq!(read_block(&first, 3), grown[3 * BLOCK_SIZE..]);

    // Block 3 lies past `second`'s end on Linux, so three fetched blocks are not all of `second`'s.
    read_block(&second, 1);
    read_block(&second, 2);
    assert_eq!(read_block(&second, 0), grown[..BLOCK_SIZE]);
}

#[test]
fn second_live_instance_of_another_etag_gets_its_own_mirror() {
    let _scope = ambient::test_guard();
    let scn = Scenario::persistent(BLOCK_SIZE * 2);
    let stable = scn.local_path_base();

    let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&first, 0);
    let second = scn.open_kept(Populate::No, "v2", OpenPath::Sync);
    assert_eq!(first.local_path, stable);
    assert_ne!(second.local_path, stable);

    let second_path = second.local_path.clone();
    read_block(&second, 0);
    drop(second);
    assert!(!second_path.exists());
    assert_eq!(read_block(&first, 1), scn.data[BLOCK_SIZE..]);

    drop(first);
    let third = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    assert_eq!(third.local_path, stable);
}

#[test]
fn shared_mirror_is_removed_when_any_holder_saw_the_etag_move() {
    let _scope = ambient::test_guard();
    let scn = Scenario::persistent(BLOCK_SIZE * 2);
    let stable = scn.local_path_base();

    let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    let second = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&second, 0);
    second.set_etag(Some("v2".to_string()));
    drop(second);
    drop(first);

    assert!(!stable.exists());
    assert!(!meta::meta_path(&stable).exists());
}

#[test]
fn second_persistent_config_on_the_dir_keeps_its_own_mirrors() {
    let _scope = ambient::test_guard();
    let mut scn = Scenario::persistent(BLOCK_SIZE * 2);
    let stable = scn.local_path_base();

    let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&first, 0);

    let remote_dir = scn.remote_path.parent().unwrap().to_path_buf();
    let local_dir = scn.config.local_dir().to_path_buf();
    scn.config = Arc::new(
        DiskCacheConfig::new(remote_dir, local_dir)
            .unwrap()
            .with_mirror_mode(MirrorMode::Persistent)
            .unwrap(),
    );
    let second = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&second, 0);

    assert_eq!(read_block(&first, 0), scn.data[..BLOCK_SIZE]);
    assert_ne!(second.local_path, stable);
}

#[test]
fn mirror_is_removed_when_the_etag_moved_while_open() {
    let _scope = ambient::test_guard();
    let scn = Scenario::persistent(BLOCK_SIZE * 2);
    let stable = scn.local_path_base();

    let cache = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&cache, 0);
    cache.set_etag(Some("v2".to_string()));
    drop(cache);

    assert!(!stable.exists());
    assert!(!meta::meta_path(&stable).exists());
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
fn an_unreadable_meta_leaves_the_stable_mirror_alone() {
    let _scope = ambient::test_guard();
    let scn = Scenario::persistent(BLOCK_SIZE * 2);
    let stable = scn.local_path_base();

    let first = scn.open_kept(Populate::No, "v1", OpenPath::Sync);
    read_block(&first, 0);
    drop(first);
    let meta_path = meta::meta_path(&stable);
    fs::remove_file(&meta_path).unwrap();
    fs::create_dir(&meta_path).unwrap();

    let second = scn.open_kept(Populate::Blocking, "v1", OpenPath::Sync);
    assert_ne!(second.local_path, stable);
    assert_eq!(
        fs::read(&stable).unwrap()[..BLOCK_SIZE],
        scn.data[..BLOCK_SIZE]
    );
}

#[test]
fn selecting_persistent_again_keeps_the_dir_lock() {
    let dir = tempfile::tempdir().unwrap();
    let config = DiskCacheConfig::new(dir.path().to_path_buf(), dir.path().to_path_buf())
        .unwrap()
        .with_mirror_mode(MirrorMode::Persistent)
        .unwrap()
        .with_mirror_mode(MirrorMode::Persistent)
        .unwrap();
    assert_eq!(config.mirror_mode(), MirrorMode::Persistent);
}
