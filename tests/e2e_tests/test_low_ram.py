import pytest
import uuid

from e2e_tests.models import QdrantContainerConfig

pytest.skip("disabled until low-ram test data is updated", allow_module_level=True)


class TestLowRam:
    """Test Qdrant behavior under low RAM conditions."""

    @pytest.mark.parametrize("storage_from_archive", ["storage.tar.xz"], indirect=True)
    def test_oom_with_insufficient_memory(self, qdrant_container_factory, storage_from_archive):
        """
        Test that Qdrant OOMs when started with insufficient memory.
        """
        print("Starting container with 128MB memory limit - expecting OOM...")
        unique_suffix = str(uuid.uuid4())[:8]
        config = QdrantContainerConfig(
            name=f"qdrant-oom-{unique_suffix}",
            mem_limit="128m",
            volumes={str(storage_from_archive): {'bind': '/qdrant/storage', 'mode': 'rw'}},
            environment={"QDRANT__STORAGE__HANDLE_COLLECTION_LOAD_ERRORS": "true"},
            remove=False,
            exit_on_error=False  # Don't raise error when Qdrant fails to start
        )
        oom_container_info = qdrant_container_factory(config)

        oom_container = oom_container_info.container

        exit_code = oom_container.wait()['StatusCode']

        assert exit_code == 137, f"Expected exit code 137 (OOM), but got {exit_code}"
