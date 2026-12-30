import pytest
import time
import uuid
from docker.types import Mount
from typing import Literal

from qdrant_client import models

from e2e_tests.client_utils import ClientUtils, VECTOR_SIZE
from e2e_tests.models import QdrantContainerConfig

NO_SPACE_MSG = "No space left on device:"
# Logged each time the optimizer gives up on a full disk. It tries again every 5s.
NO_SPACE_TO_OPTIMIZE_MSG = "Not enough space available for optimization"


def container_logs(container) -> str:
    return container.logs().decode("utf-8")


class TestLowDisk:
    """Test Qdrant behavior under low disk conditions."""

    @staticmethod
    def insert_points_and_search(client: ClientUtils, collection_name, points_amount):
        collection_config = {
            "vectors": {
                "size": VECTOR_SIZE,
                "distance": "Cosine"
            }
        }
        client.create_collection(collection_name, collection_config)
        for points_batch in client.generate_points(points_amount):
            client.insert_points(collection_name, points_batch)

        client.search_points(collection_name)

    @staticmethod
    def wait_for_indexing_attempts(client: ClientUtils, container, collection_name, timeout: int = 30):
        """Wait until indexing finishes, or fails for lack of space and fails again when retried."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            info = client.client.get_collection(collection_name)
            # The status can still be green before indexing starts, so check the vectors too
            if info.status == models.CollectionStatus.GREEN and info.indexed_vectors_count:
                return
            if container_logs(container).count(NO_SPACE_TO_OPTIMIZE_MSG) >= 2:
                return
            time.sleep(0.5)

    @staticmethod
    def insert_points_then_index(client: ClientUtils, container, collection_name, points_amount):
        """
        Disable indexing, create collection, insert points up to
        a point when there is no space left on disk, then start indexing.
        Wait for indexing attempts then send a search request.
        @param client:
        @param container:
        @param collection_name:
        @param points_amount:
        @return:
        """
        collection_config = {
            "vectors": {
                "size": VECTOR_SIZE,
                "distance": "Cosine"
            },
            "optimizers_config": {
                "indexing_threshold": 0,
                "default_segment_number": 2
            },
            "wal_config": {
                "wal_capacity_mb": 1
            }
        }
        client.create_collection(collection_name, collection_config)
        for points_batch in client.generate_points(points_amount):
            res = client.insert_points(collection_name, points_batch, quit_on_ood=True)
            if res == "ood":
                break

        # start indexing
        collection_params = {
            "optimizers_config": {
                "indexing_threshold": 10
            }
        }
        client.update_collection(collection_name, collection_params)
        TestLowDisk.wait_for_indexing_attempts(client, container, collection_name)
        client.search_points(collection_name)

    @pytest.mark.parametrize("test_mode", ["search", "indexing"])
    def test_low_disk_handling(self, qdrant_container_factory, test_mode: Literal["search", "indexing"]):
        """
        Test that Qdrant handles low disk conditions gracefully. Start a container with limited tmpfs mount (10MB),
        perform operations, ensure container doesn't crash.

        Args:
            test_mode: Either "search" (test during points insertion) or "indexing" (test during index building)
        """
        unique_suffix = str(uuid.uuid4())[:8]
        config = QdrantContainerConfig(
            name=f"qdrant-ood-{test_mode}-{unique_suffix}",
            mounts=[
                Mount(
                    target="/qdrant/storage",
                    source=None,
                    type="tmpfs",
                    tmpfs_size=10240000  # 10MB
                )
            ],
            remove=False  # Keep for logs
        )
        container_info = qdrant_container_factory(config)

        # Create ClientUtils instance for this container
        client = ClientUtils(host=container_info.host, port=container_info.http_port)
        collection_name = "low-disk"

        if test_mode == "search":
            # The default WAL doesn't fit on the disk, so every batch fails
            self.insert_points_and_search(client, collection_name, points_amount=500)
        elif test_mode == "indexing":
            # The disk is full after about 300 batches, and the test stops inserting
            self.insert_points_then_index(client, container_info.container, collection_name, points_amount=2000)

        # Give some time for logs to be written
        deadline = time.time() + 5
        while NO_SPACE_MSG not in (logs := container_logs(container_info.container)) and time.time() < deadline:
            time.sleep(0.2)
        assert NO_SPACE_MSG in logs, f"'{NO_SPACE_MSG}' log message not found in container logs"

        print(f"{test_mode}: OK")
