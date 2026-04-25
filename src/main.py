import asyncio
import logging
from fastapi import FastAPI
from api import endpoints
from api.endpoints import router
from services.worker import EventWorker
from storage.sqlite_store import SQLiteStore
from contextlib import asynccontextmanager
from queue import Queue

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

store = SQLiteStore("events.db")
event_queue = Queue()
worker = EventWorker(store, event_queue)

endpoints.store = store
endpoints.event_queue = event_queue

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting worker...")
    worker_task = asyncio.create_task(worker.start())
    yield
    logger.info("Stopping worker...")
    worker.stop()
    await asyncio.sleep(0.1)
    worker_task.cancel()
    logger.info("Worker stopped.")

app = FastAPI(title="Pub-Sub Log Aggregator", lifespan=lifespan)
@app.get("/")
async def root():
    return {"message": "Aplikasi Pub-Sub Log Aggregator Berhasil Jalan!"}

app.include_router(router)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8081)