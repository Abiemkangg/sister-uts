# Pub-Sub Log Aggregator

Pub-Sub Log Aggregator built with FastAPI, background worker processing, and SQLite storage with deduplication.

## Features

- Publisher to API ingestion flow
- Background worker processing
- Deduplication by `(topic, event_id)`
- SQLite persistent storage
- Stats endpoint for monitoring
- Docker Compose support

## Project Structure

```text
.
├── docker-compose.yml
├── run_demo.ps1
├── README.md
└── src
    ├── Dockerfile
    ├── main.py
    ├── requirements.txt
    ├── api
    ├── internal_queue
    ├── models
    ├── publisher
    ├── services
    ├── storage
    └── tests
```

## Run with Docker Compose

```bash
docker compose down --remove-orphans
docker compose up -d --build aggregator
docker compose up -d publisher
docker compose ps
```

Stop services:

```bash
docker compose down
```

## Run Locally

```bash
pip install -r src/requirements.txt
python src/main.py
```

## API Endpoints

- `GET /`
- `POST /publish`
- `GET /events`
- `GET /stats`

Default base URL for Docker Compose: `http://localhost:8081`

## Postman Request Example

`POST /publish`

```json
{
  "topic": "sensor",
  "event_id": "evt-001",
  "timestamp": "2026-04-25T10:00:00Z",
  "source": "device-1",
  "payload": {
    "temp": 25.5
  }
}
```

## Stress Test

```bash
python src/publisher/stress_test.py --base-url http://localhost:8081 --total 5000 --batch-size 500 --duplicate-count 500 --wait-timeout 120
```

## Automated Demo Flow

```bash
powershell -NoProfile -ExecutionPolicy Bypass -File .\run_demo.ps1 -Total 5000 -BatchSize 500 -DuplicateCount 500 -WaitTimeout 120
```

## Testing

Run from `src` folder:

```bash
pytest -v
```
