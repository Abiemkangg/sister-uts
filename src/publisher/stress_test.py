import argparse
import time
import uuid
from datetime import datetime, timezone

import httpx


def make_event(topic: str, source: str, event_id: str, index: int) -> dict:
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "payload": {
            "index": index,
            "trace_id": str(uuid.uuid4()),
            "message": f"stress event {index}",
        },
    }


def get_stats(client: httpx.Client, base_url: str) -> dict:
    response = client.get(f"{base_url}/stats")
    response.raise_for_status()
    return response.json()


def run_stress_test(
    base_url: str,
    topic: str,
    source: str,
    total: int,
    batch_size: int,
    duplicate_count: int,
    wait_timeout: int,
) -> None:
    if duplicate_count < 0 or duplicate_count >= total:
        raise ValueError("duplicate_count harus >= 0 dan < total")

    unique_count = total - duplicate_count
    run_id = int(time.time())

    unique_ids = [f"stress-{run_id}-{i}" for i in range(unique_count)]
    duplicate_ids = [unique_ids[i % unique_count] for i in range(duplicate_count)]
    all_ids = unique_ids + duplicate_ids

    with httpx.Client(timeout=30.0) as client:
        before = get_stats(client, base_url)

        sent = 0
        batch_no = 0
        for start in range(0, total, batch_size):
            batch_no += 1
            end = min(start + batch_size, total)
            events = [
                make_event(topic, source, all_ids[i], i + 1)
                for i in range(start, end)
            ]

            response = client.post(f"{base_url}/publish", json=events)
            response.raise_for_status()
            sent += len(events)
            print(f"Batch {batch_no}: OK ({sent}/{total})")

        deadline = time.time() + wait_timeout
        while True:
            after = get_stats(client, base_url)
            processed_delta = (
                (after["unique_processed"] - before["unique_processed"])
                + (after["duplicate_dropped"] - before["duplicate_dropped"])
            )
            if processed_delta >= total or time.time() >= deadline:
                break
            time.sleep(0.5)

    received_delta = after["received"] - before["received"]
    unique_delta = after["unique_processed"] - before["unique_processed"]
    duplicate_delta = after["duplicate_dropped"] - before["duplicate_dropped"]

    expected_received = total
    expected_unique = unique_count
    expected_duplicate = duplicate_count

    print("\n=== Verifikasi Deduplication ===")
    print(f"Expected received         : {expected_received}")
    print(f"Actual received delta     : {received_delta}")
    print(f"Expected unique_processed : {expected_unique}")
    print(f"Actual unique delta       : {unique_delta}")
    print(f"Expected duplicate_dropped: {expected_duplicate}")
    print(f"Actual duplicate delta    : {duplicate_delta}")

    if (
        received_delta == expected_received
        and unique_delta == expected_unique
        and duplicate_delta == expected_duplicate
    ):
        print("STATUS: PASS")
    else:
        print("STATUS: FAIL")


def main() -> None:
    parser = argparse.ArgumentParser(description="Stress test 5000 traffic + verifikasi deduplikasi")
    parser.add_argument("--base-url", default="http://localhost:8081", help="Base URL API")
    parser.add_argument("--topic", default="stress", help="Topik event")
    parser.add_argument("--source", default="stress-tester", help="Source event")
    parser.add_argument("--total", type=int, default=5000, help="Total event yang dikirim")
    parser.add_argument("--batch-size", type=int, default=500, help="Ukuran batch per request")
    parser.add_argument("--duplicate-count", type=int, default=500, help="Jumlah event duplikat")
    parser.add_argument("--wait-timeout", type=int, default=30, help="Timeout tunggu worker selesai (detik)")
    args = parser.parse_args()

    run_stress_test(
        base_url=args.base_url.rstrip("/"),
        topic=args.topic,
        source=args.source,
        total=args.total,
        batch_size=args.batch_size,
        duplicate_count=args.duplicate_count,
        wait_timeout=args.wait_timeout,
    )


if __name__ == "__main__":
    main()
