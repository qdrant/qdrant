import pathlib
import time
from concurrent.futures import ThreadPoolExecutor

import requests

from .fixtures import create_collection, upsert_random_points
from .utils import *


def test_metrics_scrapes_do_not_block_telemetry(tmp_path: pathlib.Path):
    peer_urls, _, _ = start_cluster(tmp_path, 1)
    peer_url = peer_urls[0]

    # Enough segments for a /metrics scrape (walks all segments) to take a while
    for i in range(20):
        create_collection(peer_url, collection=f"c{i}", default_segment_number=8)
        upsert_random_points(peer_url, 1000, collection_name=f"c{i}")

    def get(path: str) -> float:
        requests.get(f"{peer_url}{path}", timeout=60).raise_for_status()
        return time.monotonic()

    with ThreadPoolExecutor(32) as pool:
        scrapes = [pool.submit(get, "/metrics") for _ in range(32)]
        time.sleep(0.02)
        # Cheap telemetry that touches no segment. A node-wide telemetry lock would queue it behind
        # the scrapes, so we check completion order rather than latency to stay robust on slow CI.
        probe = get("/telemetry?details_level=0")
        finished_later = sum(scrape.result() > probe for scrape in scrapes)

    assert finished_later >= 16, f"only {finished_later}/32 scrapes finished after the probe"
