import argparse
import time
import uuid
from datetime import datetime, timezone

import httpx


def make_event(topic: str, source: str, index: int, duplicate: bool = False) -> dict:
    event_id = f"evt-{index}" if not duplicate else "evt-dup-001"
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "payload": {
            "index": index,
            "trace_id": str(uuid.uuid4()),
            "message": f"event ke-{index}",
        },
    }


def post_event(client: httpx.Client, base_url: str, event: dict) -> bool:
    url = f"{base_url}/publish"
    try:
        resp = client.post(url, json=event)
    except httpx.HTTPError as exc:
        print(f"POST /publish -> ERROR | {exc}")
        return False

    print(f"POST /publish -> {resp.status_code} | {resp.text}")
    return resp.status_code == 202


def show_stats(client: httpx.Client, base_url: str) -> None:
    resp = client.get(f"{base_url}/stats")
    print(f"GET /stats -> {resp.status_code} | {resp.text}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Simple publisher untuk demo Pub-Sub Log Aggregator")
    parser.add_argument("--base-url", default="http://localhost:8081", help="Base URL API")
    parser.add_argument("--topic", default="demo", help="Topik event")
    parser.add_argument("--source", default="publisher-script", help="Source event")
    parser.add_argument("--count", type=int, default=5, help="Jumlah event unik")
    parser.add_argument("--delay", type=float, default=0.3, help="Delay antar event (detik)")
    parser.add_argument("--loop", action="store_true", help="Kirim event terus menerus sampai dihentikan")
    args = parser.parse_args()

    base_url = args.base_url.rstrip("/")
    sent = 0

    with httpx.Client(timeout=10.0) as client:
        if args.loop:
            print("Mode loop aktif. Tekan Ctrl+C untuk berhenti.")
            while True:
                sent += 1
                post_event(client, base_url, make_event(args.topic, args.source, sent))
                time.sleep(args.delay)

        print("Kirim event unik...")
        for i in range(1, args.count + 1):
            post_event(client, base_url, make_event(args.topic, args.source, i))
            time.sleep(args.delay)

        print("\nKirim event duplikat 2x...")
        dup = make_event(args.topic, args.source, 999, duplicate=True)
        post_event(client, base_url, dup)
        post_event(client, base_url, dup)

        print("\nCek statistik akhir...")
        show_stats(client, base_url)


if __name__ == "__main__":
    main()