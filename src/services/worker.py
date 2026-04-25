import asyncio
import logging
from queue import Queue
from models.event import Event
from storage.sqlite_store import SQLiteStore

logger = logging.getLogger(__name__)

class EventWorker:
    """Worker untuk memproses event dari queue dan menyimpannya ke database."""
    def __init__(self, store: SQLiteStore, event_queue: Queue):
        self.store = store
        self.event_queue = event_queue
        self._running = True
        logging.basicConfig(level=logging.INFO)

    def stop(self):
        """Mengirim sinyal untuk menghentikan worker."""
        self._running = False
        self.event_queue.put(None)

    async def start(self):
        """Memulai worker loop untuk memproses event."""
        logging.info("Event worker started.")
        while self._running:
            try:
                loop = asyncio.get_running_loop()
                event_data = await loop.run_in_executor(None, self.event_queue.get)

                if event_data is None:
                    break

                if self.store.is_duplicate(event_data["topic"], event_data["event_id"]):
                    self.store.increment_stat("duplicate_dropped")
                else:
                    event = Event(**event_data)
                    self.store.save_event(event.model_dump())
            except Exception as e:
                logging.error(f"Error di worker: {e}")
        
        logging.info("Event worker stopped.")
