import sqlite3
import json
from datetime import datetime
from typing import List, Optional

class SQLiteStore:
    def __init__(self, db_path: str = "events.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    source TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    processed_at TEXT NOT NULL,
                    UNIQUE(topic, event_id)
                )
            """)
            cursor.execute("CREATE TABLE IF NOT EXISTS stats (key TEXT PRIMARY KEY, value INTEGER DEFAULT 0)")
            cursor.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('received', 0)")
            cursor.execute("INSERT OR IGNORE INTO stats (key, value) VALUES ('duplicate_dropped', 0)")
            conn.commit()

    def is_duplicate(self, topic: str, event_id: str) -> bool:
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT 1 FROM events WHERE topic = ? AND event_id = ?", (topic, event_id))
            return cursor.fetchone() is not None

    def save_event(self, event_data: dict) -> bool:
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "INSERT INTO events (topic, event_id, timestamp, source, payload, processed_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (event_data['topic'], event_data['event_id'], event_data['timestamp'], 
                     event_data['source'], json.dumps(event_data['payload']), datetime.utcnow().isoformat())
                )
                conn.commit()
                return True
        except sqlite3.IntegrityError:
            return False

    def increment_stat(self, key: str):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("UPDATE stats SET value = value + 1 WHERE key = ?", (key,))
            conn.commit()

    def get_stats(self) -> dict:
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT key, value FROM stats")
            stats = dict(cursor.fetchall())
            cursor.execute("SELECT COUNT(*) FROM events")
            stats['unique_processed'] = cursor.fetchone()[0]
            cursor.execute("SELECT DISTINCT topic FROM events")
            stats['topics'] = [row[0] for row in cursor.fetchall()]
            return stats

    def get_events(self, topic: Optional[str] = None) -> List[dict]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            if topic:
                cursor.execute("SELECT * FROM events WHERE topic = ?", (topic,))
            else:
                cursor.execute("SELECT * FROM events")
            return [{"topic": r["topic"], "event_id": r["event_id"], "timestamp": r["timestamp"], 
                     "source": r["source"], "payload": json.loads(r["payload"])} for r in cursor.fetchall()]

    def close(self):
        """Kompatibilitas API: tidak ada koneksi persisten yang perlu ditutup."""
        return None
