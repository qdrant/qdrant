use std::alloc::Layout;
use std::borrow::Cow;
use std::io::Write as _;
use std::sync::Arc;

use common::ambient;
use common::fs::atomic_save;
use common::generic_consts::Random;
use common::types::PointOffsetType;
#[cfg(target_os = "linux")]
use common::universal_io::IoUringFs;
use common::universal_io::{
    CachedFs, CachedReadFs, DiskCache, DiskCacheConfig, DiskCacheFs, DiskCacheFsContext, MmapFile,
    MmapFs, Populate, UniversalRead, UniversalReadFs,
};
use fs_err as fs;
use rand::RngExt;
use rstest::rstest;
use tempfile::Builder;

use super::header::Header;
use super::*;
use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::HnswM;
use crate::index::hnsw_index::graph::HnswGraph;
use crate::index::hnsw_index::graph_layers::GraphLayers;

struct TestGraphLinksVectors {
    base_vectors: Vec<Vec<u8>>,
    link_vectors: Vec<Vec<u8>>,
    vectors_layout: GraphLinksVectorsLayout,
}

impl TestGraphLinksVectors {
    fn new(count: usize, base_align: usize, link_align: usize) -> Self {
        let mut rng = rand::rng();
        let base_len = base_align * 7;
        let link_len = link_align * 5;
        Self {
            base_vectors: (0..count)
                .map(|_| (0..base_len).map(|_| rng.random()).collect())
                .collect(),
            link_vectors: (0..count)
                .map(|_| (0..link_len).map(|_| rng.random()).collect())
                .collect(),
            vectors_layout: GraphLinksVectorsLayout {
                base: Layout::from_size_align(base_len, base_align).unwrap(),
                link: Layout::from_size_align(link_len, link_align).unwrap(),
            },
        }
    }

    fn assert_base_vector(&self, point_id: PointOffsetType, level: usize, bytes: &[u8]) {
        if level == 0 {
            assert_eq!(bytes, self.base_vectors[point_id as usize]);
        } else {
            assert!(bytes.is_empty());
        }
    }

    fn assert_link_vector(&self, link: PointOffsetType, bytes: &[u8]) {
        assert_eq!(bytes, self.link_vectors[link as usize]);
    }
}

impl GraphLinksVectors for TestGraphLinksVectors {
    fn for_base_vector(
        &self,
        point_id: PointOffsetType,
        f: &mut dyn FnMut(&[u8]) -> OperationResult<()>,
    ) -> OperationResult<()> {
        f(&self.base_vectors[point_id as usize])
    }

    fn get_link_vector(&self, point_id: PointOffsetType) -> OperationResult<Cow<'_, [u8]>> {
        Ok(Cow::Borrowed(&self.link_vectors[point_id as usize]))
    }

    fn vectors_layout(&self) -> GraphLinksVectorsLayout {
        self.vectors_layout
    }
}

fn random_links(
    points_count: usize,
    max_levels_count: usize,
    hnsw_m: &HnswM,
) -> Vec<Vec<Vec<PointOffsetType>>> {
    let mut rng = rand::rng();
    (0..points_count)
        .map(|_| {
            let levels_count = rng.random_range(1..max_levels_count);
            (0..levels_count)
                .map(|level| {
                    let mut max_links_count = hnsw_m.level_m(level);
                    max_links_count *= 2; // Simulate additional payload links.
                    let links_count = rng.random_range(0..max_links_count);
                    // Distinct, as in a graph: packed links read a repeat as padding.
                    let mut links = Vec::with_capacity(links_count);
                    while links.len() < links_count {
                        let link = rng.random_range(0..points_count) as PointOffsetType;
                        if !links.contains(&link) {
                            links.push(link);
                        }
                    }
                    links
                })
                .collect()
        })
        .collect()
}

fn check_links(
    mut left: Vec<Vec<Vec<PointOffsetType>>>,
    right: &GraphLinks,
    vectors: &Option<TestGraphLinksVectors>,
) {
    let mut right_links = right.to_edges_impl(|point_id, level| {
        let links: Vec<_> = if let Some(vectors) = vectors {
            let (base_vector, iter) = right.links_with_vectors(point_id, level);
            vectors.assert_base_vector(point_id, level, base_vector);
            iter.map(|(link, bytes)| {
                vectors.assert_link_vector(link, bytes);
                link
            })
            .collect()
        } else {
            right.links(point_id, level).collect()
        };
        assert_eq!(links.is_empty(), right.links_empty(point_id, level));
        links
    });
    if let Some(vectors) = vectors {
        for point_id in 0..right.num_points() as PointOffsetType {
            vectors.assert_base_vector(point_id, 0, right.base_vector(point_id));
        }
    }
    for links in [&mut left, &mut right_links].iter_mut() {
        links.iter_mut().for_each(|levels| {
            levels
                .iter_mut()
                .enumerate()
                .for_each(|(level_idx, links)| {
                    *links = normalize_links(
                        right.view().sorted_count(level_idx),
                        std::mem::take(links),
                    );
                })
        });
    }
    assert_eq!(left, right_links);
}

/// Test that random links can be saved by [`serialize_graph_links`] and
/// loaded correctly by a [`GraphLinks`] impl.
#[rstest]
#[case::plain(GraphLinksFormat::Plain, 8, 8)]
#[case::compressed(GraphLinksFormat::Compressed, 8, 8)]
#[case::comp_vec_1_16(GraphLinksFormat::CompressedWithVectors, 1, 16)]
#[case::comp_vec_4_1(GraphLinksFormat::CompressedWithVectors, 4, 1)]
#[case::comp_vec_4_16(GraphLinksFormat::CompressedWithVectors, 4, 16)]
fn test_save_load(
    #[case] format: GraphLinksFormat,
    #[case] base_align: usize,
    #[case] link_align: usize,
) {
    let points_count = 1000;
    let max_levels_count = 10;
    let hnsw_m = HnswM::new2(8);

    let path = Builder::new().prefix("graph_dir").tempdir().unwrap();
    let links_file = path.path().join("links.bin");
    let links = random_links(points_count, max_levels_count, &hnsw_m);

    let vectors = format
        .is_with_vectors()
        .then(|| TestGraphLinksVectors::new(points_count, base_align, link_align));

    let format_param = format.with_param_for_tests(vectors.as_ref());
    atomic_save(&links_file, |writer| {
        serialize_graph_links(links.clone(), format_param, hnsw_m, writer)
    })
    .unwrap();

    for residency in [
        GraphLinksResidency::Cold,
        GraphLinksResidency::Cached,
        GraphLinksResidency::Pinned,
    ] {
        let cmp_links =
            GraphLinks::load_universal(&MmapFs, &links_file, format, residency).unwrap();
        check_links(links.clone(), &cmp_links, &vectors);
    }
}

/// Test that [`GraphLinksFile`] returns the same links as the ones passed to
/// [`serialize_graph_links`].
#[rstest]
#[case::mmap(MmapFs)]
#[cfg_attr(target_os = "linux", case::io_uring(IoUringFs))]
fn test_links_file_links<F: UniversalReadFs>(
    #[case] fs: F,
    #[values(
        // GraphLinksFormat::Compressed
        None,
        // GraphLinksFormat::CompressedWithVectors
        Some((4, 16)), // f32, binary q
        Some((4, 1)), // f32, scalar q u8
        Some((1, 1)), // u8, scalar q u8
        // Fantasy layouts to catch alignment issues. (glibc min alignment is 16)
        Some((1, 64)), Some((64, 1)), Some((64, 64)))
    ]
    aligns: Option<(usize, usize)>,
    #[values(UpperReindexSource::LinksFile, UpperReindexSource::Sidecar)]
    upper_reindex_source: UpperReindexSource,
) {
    let format = match aligns {
        None => GraphLinksFormat::Compressed,
        Some(_) => GraphLinksFormat::CompressedWithVectors,
    };
    let hnsw_m = HnswM::new2(8);
    let links = random_links(1000, 10, &hnsw_m);
    let vectors = aligns
        .map(|(base_align, link_align)| TestGraphLinksVectors::new(1000, base_align, link_align));

    let path = Builder::new().prefix("graph_dir").tempdir().unwrap();
    let links_file = path.path().join("links.bin");
    atomic_save(&links_file, |writer| {
        serialize_graph_links(
            links.clone(),
            format.with_param_for_tests(vectors.as_ref()),
            hnsw_m,
            writer,
        )
    })
    .unwrap();

    let file = fs
        .open(
            &links_file,
            GraphLinks::open_options(GraphLinksResidency::Cold),
            Default::default(),
        )
        .unwrap();
    let upper_reindex_file = match upper_reindex_source {
        UpperReindexSource::LinksFile => None,
        UpperReindexSource::Sidecar => {
            let links =
                GraphLinks::load_universal(&MmapFs, &links_file, format, GraphLinksResidency::Cold)
                    .unwrap();
            save_upper_reindex(path.path(), &links).unwrap();
            let options = GraphLinksFile::<F::File>::upper_reindex_open_options(Populate::Blocking);
            Some(
                fs.open(upper_reindex_path(path.path()), options, Default::default())
                    .unwrap(),
            )
        }
    };
    let view = GraphLinksFile::<F::File>::open(file, format, upper_reindex_file).unwrap();
    assert_eq!(view.upper_reindex_source(), upper_reindex_source);
    for (point_id, levels) in (0..).zip(&links) {
        assert_eq!(view.point_level(point_id).unwrap(), levels.len() - 1);
    }
    assert!(view.point_level(links.len() as PointOffsetType).is_err());
    let arena = stumpalo::Arena::new();
    let max_levels = links.iter().map(|levels| levels.len()).max().unwrap_or(0);
    // Asking for a level a point is not on fails instead of reading the entry
    // of another point.
    for level in 1..max_levels {
        if let Some((below, _)) = (0..).zip(&links).find(|(_, levels)| levels.len() == level) {
            let result = view.links(&arena, &[below], level, |_, _| {});
            assert!(result.is_err(), "point {below} is not on level {level}");
        }
    }
    for level in 0..max_levels {
        let level_m = hnsw_m.level_m(level);
        let point_ids = (0..links.len() as PointOffsetType)
            .filter(|&id| links[id as usize].len() > level)
            .collect::<Vec<_>>();
        for chunk in point_ids.chunks(17) {
            let check = |position: usize, links_iter: Vec<PointOffsetType>| {
                assert_eq!(
                    normalize_links(level_m, links_iter),
                    normalize_links(level_m, links[chunk[position] as usize][level].clone()),
                );
            };
            view.links(&arena, chunk, level, |position, iter| {
                check(position, iter.collect())
            })
            .unwrap();
            if let Some(vectors) = &vectors {
                view.links_with_vectors(
                    &arena,
                    chunk,
                    level,
                    |position, base_vector, iter, link_vectors| {
                        vectors.assert_base_vector(chunk[position], level, base_vector);
                        let links_iter = iter
                            .zip(link_vectors)
                            .map(|(link, bytes)| {
                                vectors.assert_link_vector(link, bytes);
                                link
                            })
                            .collect();
                        check(position, links_iter);
                        Ok(())
                    },
                )
                .unwrap();
            }
        }
    }

    if let Some(vectors) = &vectors {
        for point_id in 0..links.len() as PointOffsetType {
            let base_vector = view.read_base_vector(point_id, 1).unwrap();
            vectors.assert_base_vector(point_id, 0, &base_vector);
        }
    }
}

#[rstest]
#[case::uncompressed(GraphLinksFormat::Plain)]
#[case::compressed(GraphLinksFormat::Compressed)]
#[case::compressed_with_vectors(GraphLinksFormat::CompressedWithVectors)]
fn test_graph_links_construction(#[case] format: GraphLinksFormat) {
    let hnsw_m = HnswM::new2(8);

    let vectors = format
        .is_with_vectors()
        .then(|| TestGraphLinksVectors::new(100, 8, 8));

    let check = |links: Vec<Vec<Vec<PointOffsetType>>>| {
        let format_param = format.with_param_for_tests(vectors.as_ref());
        let cmp_links = GraphLinks::new_from_edges(links.clone(), format_param, hnsw_m).unwrap();
        check_links(links, &cmp_links, &vectors);
    };

    // no points
    check(vec![]);

    // 2 points without any links
    check(vec![vec![vec![]], vec![vec![]]]);

    // one link at level 0
    check(vec![vec![vec![1]], vec![vec![0]]]);

    // 3 levels with no links at second level
    check(vec![
        vec![vec![1, 2]],
        vec![vec![0, 2], vec![], vec![2]],
        vec![vec![0, 1], vec![], vec![1]],
    ]);

    // 3 levels with no links at last level
    check(vec![
        vec![vec![1, 2], vec![2], vec![]],
        vec![vec![0, 2], vec![1], vec![]],
        vec![vec![0, 1]],
    ]);

    // 4 levels with random nonexistent links
    check(vec![
        vec![vec![1, 2, 5, 6]],
        vec![vec![0, 2, 7, 8], vec![], vec![34, 45, 10]],
        vec![vec![0, 1, 2], vec![3, 5, 9], vec![9, 8], vec![9], vec![]],
        vec![vec![0, 1, 5, 6], vec![1, 5, 0]],
        vec![vec![0, 1, 9, 18], vec![1, 5, 6], vec![5], vec![9]],
    ]);

    // fully random links
    check(random_links(100, 10, &hnsw_m));
}

#[rstest]
#[case::preopen(true)]
#[case::plain_open(false)]
fn test_preopen_prefetches_offsets(#[case] preopen: bool) {
    let _scope = ambient::test_guard();
    let format = GraphLinksFormat::Compressed;
    let residency = GraphLinksResidency::Cold;
    let hnsw_m = HnswM::new2(8);
    let tmp = Builder::new().prefix("graph_dir").tempdir().unwrap();
    let remote_dir = tmp.path().join("remote");
    let local_dir = tmp.path().join("local");
    fs::create_dir_all(&remote_dir).unwrap();
    fs::create_dir_all(&local_dir).unwrap();
    let links_path = GraphLayers::get_links_path(&remote_dir, format);
    // Enough points to push the offsets past the first cache block.
    let links = random_links(5000, 10, &hnsw_m);
    atomic_save(&links_path, |writer| {
        let param = format.with_param_for_tests(None::<&TestGraphLinksVectors>);
        serialize_graph_links(links, param, hnsw_m, writer)
    })
    .unwrap();
    let remote_bytes = fs::read(&links_path).unwrap();
    let header = Header::parse(&remote_bytes, format).unwrap();
    let offsets = header.offsets_range().unwrap();
    // Header, level offsets and the reindex table: past the first cache block too.
    let reindex = 0..header.reindex_end();

    let fs = DiskCacheFs::<MmapFile>::from_context(DiskCacheFsContext {
        config: Arc::new(DiskCacheConfig::new(remote_dir.clone(), local_dir).unwrap()),
        remote: Default::default(),
    })
    .unwrap();
    let mut fs = CachedFs::new(fs, &remote_dir).unwrap();
    fs.cache_file_info().unwrap();
    if preopen {
        HnswGraph::<DiskCache<MmapFile>>::preopen_universal(&fs, &remote_dir, residency).unwrap();
        futures::executor::block_on(fs.wait_all());
    }
    let options = GraphLinksFile::<DiskCache<MmapFile>>::preopen_options(residency);
    let file = fs.open(&links_path, options, Default::default()).unwrap();

    fs::OpenOptions::new()
        .write(true)
        .open(&links_path)
        .unwrap()
        .write_all(&vec![0; remote_bytes.len()])
        .unwrap();

    for range in [offsets, reindex] {
        let read = file.read_bytes(range.clone(), Random, 1).unwrap();
        let expected = &remote_bytes[range.start as usize..range.end as usize];
        assert_eq!(*read == *expected, preopen, "range {range:?}");
    }
}
