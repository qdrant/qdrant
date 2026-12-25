"""Run with: python -m unittest discover -s tools/tests -v"""

import contextlib
import importlib.util
import io
import sys
import unittest
from pathlib import Path
from unittest.mock import mock_open, patch


spec = importlib.util.spec_from_file_location(
    "smaps_view", Path(__file__).resolve().parents[1] / "smaps-view.py"
)
smaps_view = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = smaps_view
spec.loader.exec_module(smaps_view)


def mapping(path=None, permissions="r--s", size=4096, rss=1024):
    header = f"10000000-10400000 {permissions} 00000000 00:33 123"
    if path is not None:
        header += f"    {path}"
    return f"{header}\nSize: {size} kB\nRss: {rss} kB\n"


class ParseSmapsTests(unittest.TestCase):
    def test_preserves_complete_pathnames(self):
        paths = [
            "/qdrant/vector_storage/chunk.mmap",
            "/qdrant/storage with spaces/vector_storage/chunk.mmap",
            "/qdrant/vector_storage/chunk  1.mmap",
            "/qdrant/vector_storage/chunk\t1.mmap",
            "/qdrant/vector_storage/chunk.mmap (deleted)",
        ]
        for path in paths:
            for following_mapping in ("", mapping()):
                with self.subTest(path=path, last=not following_mapping):
                    stats = smaps_view.parse_smaps(
                        mapping(path) + following_mapping, r"/vector_storage/"
                    )
                    self.assertEqual(
                        stats, {(path, "r--s"): smaps_view.MapStats(4096, 1024)}
                    )

    def test_does_not_merge_distinct_pathnames(self):
        paths = [
            "/qdrant/vector_storage/first chunk.mmap",
            "/qdrant/vector_storage/second chunk.mmap",
            "/qdrant/vector_storage/first.mmap (deleted)",
            "/qdrant/vector_storage/second.mmap (deleted)",
        ]
        stats = smaps_view.parse_smaps("".join(mapping(p) for p in paths), ".*")
        self.assertEqual(
            stats, {(p, "r--s"): smaps_view.MapStats(4096, 1024) for p in paths}
        )

    def test_aggregates_repeated_mappings_by_permissions(self):
        path = "/qdrant/vector_storage/chunk 1.mmap"
        content = mapping(path) + mapping(path) + mapping(path, permissions="rw-s")
        self.assertEqual(
            smaps_view.parse_smaps(content, r"/vector_storage/"),
            {
                (path, "r--s"): smaps_view.MapStats(8192, 2048),
                (path, "rw-s"): smaps_view.MapStats(4096, 1024),
            },
        )

    def test_skips_anonymous_and_nonmatching_mappings(self):
        path = "/qdrant/vector_storage/chunk.mmap"
        content = mapping() + mapping(path) + mapping("[heap]") + mapping()
        self.assertEqual(
            smaps_view.parse_smaps(content, r"/vector_storage/"),
            {(path, "r--s"): smaps_view.MapStats(4096, 1024)},
        )

    def test_verbose_output_preserves_pathname(self):
        path = "/qdrant/vector_storage/chunk 1.mmap (deleted)"
        for following_mapping in ("", mapping()):
            with self.subTest(last=not following_mapping):
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    smaps_view.parse_smaps(
                        mapping(path) + following_mapping, r"/vector_storage/", True
                    )
                self.assertIn(f"File: {path} (r--s)", output.getvalue())
                self.assertIn("Cache percentage: 25.00%", output.getvalue())

    def test_cache_percentage_includes_complete_pathnames(self):
        content = (
            mapping("/qdrant/vector_storage/plain.mmap", rss=0)
            + mapping("/qdrant/vector_storage/chunk 1.mmap", rss=4096)
            + mapping("/qdrant/vector_storage/old.mmap (deleted)", rss=2048)
            + mapping("/unrelated/file", rss=4096)
        )
        with patch("builtins.open", mock_open(read_data=content)):
            self.assertEqual(
                smaps_view.calculate_cache_percentage(123, r"/vector_storage/"),
                {"r--s": 50.0},
            )


if __name__ == "__main__":
    unittest.main()
