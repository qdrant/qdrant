#![expect(clippy::wildcard_enum_match_arm, reason = "test code")]

mod append_only_storages;
mod batch_search_test;
mod bm25_compare;
mod byte_storage_hnsw_test;
mod byte_storage_quantization_test;
mod disbalanced_vectors_test;
mod exact_search_test;
mod fail_recovery_test;
mod filtered_recall_after_deletes_test;
mod filtering_context_check;
mod filtrable_hnsw_test;
mod fixtures;
#[cfg(feature = "gpu")]
mod gpu_hnsw_test;
mod graph_filter_memory_test;
mod graph_inline_storage_test;
mod hnsw_discover_test;
mod hnsw_incremental_build;
mod hnsw_quantized_search_test;
mod multivector_filtrable_hnsw_test;
mod multivector_hnsw_test;
mod multivector_missing_vectors_test;
mod multivector_quantization_test;
mod nested_filtering_test;
mod payload_index_test;
#[cfg(feature = "remote-indexing")]
mod remote_indexing_test;
mod scroll_filtering_test;
mod segment_builder_test;
mod segment_on_disk_snapshot;
mod segment_tests;
mod shared_filter_test;
mod sparse_discover_test;
mod sparse_idf_corpus_test;
mod sparse_query_dims_test;
mod sparse_vector_index_search_tests;
mod tenant_graph_test;
mod text_bm25_test;
mod text_statistics_test;
mod unindexed_text_match_test;
mod vector_datatypes_test;
