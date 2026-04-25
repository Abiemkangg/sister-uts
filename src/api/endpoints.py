from fastapi import APIRouter, Query
from typing import List, Union, Optional
from queue import Queue
from models.event import Event
from storage.sqlite_store import SQLiteStore
import time

router = APIRouter()
store = SQLiteStore()
event_queue = Queue()
start_time = time.time()

@router.post("/publish", status_code=202)
async def publish_event(events: Union[Event, List[Event]]):
    if isinstance(events, Event):
        events = [events]
    
    for event in events:
        event_dict = event.model_dump()
        event_dict['timestamp'] = event_dict['timestamp'].isoformat()

        store.increment_stat('received')

        event_queue.put(event_dict)
    
    return {"status": "accepted", "count": len(events)}

@router.get("/events", response_model=List[Event])
async def get_events(topic: Optional[str] = Query(None)):
    return store.get_events(topic)

@router.get("/stats")
async def get_stats():
    db_stats = store.get_stats()
    uptime = int(time.time() - start_time)
    return {
        "received": db_stats.get('received', 0),
        "unique_processed": db_stats.get('unique_processed', 0),
        "duplicate_dropped": db_stats.get('duplicate_dropped', 0),
        "topics": db_stats.get('topics', []),
        "uptime": f"{uptime}s"
    }
