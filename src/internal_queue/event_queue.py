import asyncio
from typing import Any

class InternalQueue:
    def __init__(self):
        self.queue = asyncio.Queue()

    async def put(self, item: Any):
        await self.queue.put(item)

    async def get(self) -> Any:
        return await self.queue.get()

    def task_done(self):
        self.queue.task_done()

event_queue = InternalQueue()
