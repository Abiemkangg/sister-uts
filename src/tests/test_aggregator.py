import pytest
from fastapi.testclient import TestClient
from main import app
from storage.sqlite_store import SQLiteStore
from services.worker import EventWorker
import os
import time
import asyncio
import threading
from datetime import datetime

client = TestClient(app)

@pytest.fixture(autouse=True)
def setup_test_environment():
    """Fixture untuk menyiapkan database bersih setiap kali test dijalankan"""
    test_db = f"test_events_{time.time_ns()}.db"

    from queue import Queue
    event_queue = Queue()

    test_store = SQLiteStore(test_db)
    from api import endpoints
    endpoints.store = test_store
    endpoints.event_queue = event_queue

    worker = EventWorker(test_store, event_queue)

    def run_worker():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        try:
            loop.run_until_complete(worker.start())
        finally:
            loop.close()

    thread = threading.Thread(target=run_worker, daemon=True)
    thread.start()

    try:
        yield
    finally:
        worker.stop()
        thread.join(timeout=5)

        test_store.close()

        for _ in range(10):
            if not os.path.exists(test_db):
                break
            try:
                os.remove(test_db)
                break
            except PermissionError:
                time.sleep(0.1)

def test_publish_single_event():
    """Test mengirim satu event tunggal"""
    event_data = {
        "topic": "sensor",
        "event_id": "id-001",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "device-1",
        "payload": {"temp": 25.5}
    }
    response = client.post("/publish", json=event_data)
    assert response.status_code == 202
    assert response.json()["count"] == 1

def test_deduplication_logic():
    """Test utama: Mengirim ID yang sama dua kali harus dideteksi sebagai duplikat"""
    event_id = "unique-id-999"
    event_data = {
        "topic": "test",
        "event_id": event_id,
        "timestamp": datetime.utcnow().isoformat(),
        "source": "tester",
        "payload": {"data": "hello"}
    }

    client.post("/publish", json=event_data)
    client.post("/publish", json=event_data)

    time.sleep(1)

    stats_resp = client.get("/stats")
    stats = stats_resp.json()
    
    assert stats["received"] == 2
    assert stats["unique_processed"] == 1
    assert stats["duplicate_dropped"] == 1

def test_schema_validation():
    """Test memastikan jika data tidak lengkap akan ditolak (Error 422)"""
    invalid_event = {
        "topic": "test",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "tester",
        "payload": {}
    }
    response = client.post("/publish", json=invalid_event)
    assert response.status_code == 422

def test_batch_processing():
    """Test mengirim banyak event sekaligus dalam satu request"""
    events = [
        {
            "topic": "batch",
            "event_id": f"evt-{i}",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "tester",
            "payload": {"index": i}
        } for i in range(5)
    ]
    response = client.post("/publish", json=events)
    assert response.status_code == 202
    assert response.json()["count"] == 5


def test_root_endpoint():
    """Service health check sederhana"""
    response = client.get("/")
    assert response.status_code == 200
    assert "message" in response.json()


def test_get_events_initially_empty():
    """Saat belum ada event dipublish, /events harus kosong"""
    response = client.get("/events")
    assert response.status_code == 200
    assert response.json() == []


def test_get_events_filter_by_topic():
    """Filter /events?topic=... hanya mengembalikan topic yang diminta"""
    events = [
        {
            "topic": "sensor",
            "event_id": "flt-1",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "tester",
            "payload": {"v": 1},
        },
        {
            "topic": "alarm",
            "event_id": "flt-2",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "tester",
            "payload": {"v": 2},
        },
    ]
    client.post("/publish", json=events)
    time.sleep(0.5)

    response = client.get("/events?topic=sensor")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert data[0]["topic"] == "sensor"
    assert data[0]["event_id"] == "flt-1"


def test_same_event_id_different_topic_not_duplicate():
    """
    event_id yang sama tapi topic berbeda tidak dianggap duplikat
    karena uniqueness ada di pasangan (topic, event_id)
    """
    ev1 = {
        "topic": "topic-A",
        "event_id": "shared-id",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "tester",
        "payload": {"x": 1},
    }
    ev2 = {
        "topic": "topic-B",
        "event_id": "shared-id",
        "timestamp": datetime.utcnow().isoformat(),
        "source": "tester",
        "payload": {"x": 2},
    }

    client.post("/publish", json=ev1)
    client.post("/publish", json=ev2)
    time.sleep(1)

    stats = client.get("/stats").json()
    assert stats["received"] == 2
    assert stats["unique_processed"] == 2
    assert stats["duplicate_dropped"] == 0


def test_invalid_batch_schema_returns_422():
    """Jika ada item batch invalid (misal tanpa event_id), request harus ditolak 422"""
    invalid_batch = [
        {
            "topic": "batch",
            "event_id": "ok-1",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "tester",
            "payload": {},
        },
        {
            "topic": "batch",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "tester",
            "payload": {},
        },
    ]
    response = client.post("/publish", json=invalid_batch)
    assert response.status_code == 422


def test_stats_after_batch_received_count():
    """Verifikasi counter received bertambah sesuai jumlah batch"""
    events = [
        {
            "topic": "counter",
            "event_id": f"ctr-{i}",
            "timestamp": datetime.utcnow().isoformat(),
            "source": "tester",
            "payload": {"i": i},
        }
        for i in range(3)
    ]

    response = client.post("/publish", json=events)
    assert response.status_code == 202
    assert response.json()["count"] == 3

    time.sleep(0.8)
    stats = client.get("/stats").json()
    assert stats["received"] == 3
    assert stats["unique_processed"] == 3
    assert stats["duplicate_dropped"] == 0
