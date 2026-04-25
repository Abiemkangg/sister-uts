from pydantic import BaseModel, Field
from datetime import datetime
from typing import Dict, Any, List, Union

class Event(BaseModel):
    topic: str
    event_id: str = Field(..., description="ID unik untuk setiap event")
    timestamp: datetime
    source: str
    payload: Dict[str, Any]
