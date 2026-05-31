# Real-Time Notification System

A scalable, event-driven real-time notification system built with FastAPI, PostgreSQL, Apache Kafka, and Redis.

## Features

- **Event-Driven Architecture**: Uses Kafka for reliable message processing
- **Per-User Ordering Guarantee**: All events for the same user maintain order via partition keying
- **Idempotency**: No duplicate notifications even if worker crashes
- **Async-First**: Built with async/await for high concurrency
- **Dead Letter Queue**: Failed messages routed to DLQ for investigation
- **RESTful API**: FastAPI with automatic Swagger documentation
- **Docker Ready**: Complete Docker Compose setup for production-like environment

## Tech Stack

- **Backend**: FastAPI 0.104.1, Uvicorn
- **Database**: PostgreSQL 15 (with asyncpg driver)
- **Cache**: Redis 7
- **Message Broker**: Apache Kafka 7.5.0 with Zookeeper
- **ORM**: SQLAlchemy 2.0 (async)
- **Consumer**: aiokafka 0.10.0
- **Validation**: Pydantic v2

## Quick Start

### Prerequisites

- Docker & Docker Compose
- Git

### Setup (2 minutes)

```bash
# Clone the repository
git clone <your-repo-url>
cd notification-system

# Start all services
docker-compose up -d --build

# Wait for services to be healthy (~30-45 seconds)
docker-compose ps
```

### Test the System

```bash
# Generate 20 test events
docker exec -it notification-api python kafka_demo.py

# Verify notifications in database
docker exec notification-postgres psql \
  -U notification_user \
  -d notification_db \
  -c "SELECT COUNT(*) FROM notifications;"

# Access API documentation
# Open: http://localhost:8000/docs
```

### Stop Services

```bash
docker-compose down -v
```

## API Endpoints

| Method | Endpoint                            | Description                    |
| ------ | ----------------------------------- | ------------------------------ |
| GET    | `/notifications/{user_id}`          | Get all notifications for user |
| GET    | `/notifications/{user_id}/unread`   | Get unread notifications only  |
| PATCH  | `/notifications/{id}/read`          | Mark notification as read      |
| PATCH  | `/notifications/{user_id}/read-all` | Mark all as read               |
| POST   | `/notifications/events`             | Publish a new event            |
| GET    | `/health`                           | Health check endpoint          |

### Example: Publish Event

```bash
curl -X POST http://localhost:8000/notifications/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "event_type": "post_liked",
    "from_user_id": "00000000-0000-0000-0000-000000000001",
    "to_user_id": "00000000-0000-0000-0000-000000000002",
    "timestamp": "2026-05-31T10:00:00Z",
    "data": {"post_id": "123"}
  }'
```

### Example: Get Notifications

```bash
curl http://localhost:8000/notifications/00000000-0000-0000-0000-000000000001
```

## Architecture

```
┌─────────────────────────────────────────────────┐
│  External Services / API Clients                │
└─────────────────────┬───────────────────────────┘
                      │
                      ▼
         ┌────────────────────────┐
         │    FastAPI (Port 8000) │
         │  - Validate Events     │
         │  - Publish to Kafka    │
         └────────────┬───────────┘
                      │
                      ▼
         ┌────────────────────────┐
         │  Kafka (Port 9092)     │
         │  - Topic: events (3p)  │
         │  - DLQ: events.dlq (1p)│
         └────────────┬───────────┘
                      │
                      ▼
         ┌────────────────────────┐
         │  Worker (Consumer)     │
         │  - Consume Events      │
         │  - Validate & Check    │
         │  - Save to DB          │
         └────────────┬───────────┘
                      │
                      ▼
         ┌────────────────────────┐
         │  PostgreSQL (Port 5432)│
         │  - notifications table │
         │  - User & Metadata     │
         └────────────────────────┘
```

## Key Concepts

### Per-User Ordering

- Events for the same user always go to the same Kafka partition (partition key = `to_user_id`)
- Consumer reads partitions sequentially → guarantees order per user
- Multiple partitions allow parallel processing across different users

### Idempotency

- Each event has unique `event_id`
- Before saving, check if `event_id` already exists in database
- If duplicate: skip (prevents re-processing on worker restart)

### Manual Offset Commits

- Offsets only committed after successful database save
- If crash occurs: unprocessed messages stay in Kafka queue
- On restart: worker reprocesses from last committed offset

### Dead Letter Queue

- After 3 exponential backoff retries, failed events sent to `notification-events.dlq`
- Ops team can inspect and manually reprocess failures

## Project Structure

```
notification-system/
├── app/
│   ├── __init__.py
│   ├── main.py                 # FastAPI app & lifespan
│   ├── config.py               # Settings & environment
│   ├── database.py             # SQLAlchemy setup
│   ├── models/
│   │   └── notification.py     # ORM model
│   ├── routers/
│   │   └── notifications.py    # API endpoints
│   ├── schemas/                # Pydantic models
│   ├── services/
│   │   ├── kafka_producer.py   # Event publisher
│   │   └── kafka_consumer.py   # Event consumer
│   └── websocket/              # WebSocket support (future)
├── alembic/                    # Database migrations
├── docker-compose.yml          # Services orchestration
├── Dockerfile                  # Container image
├── requirements.txt            # Python dependencies
├── worker.py                   # Kafka consumer entry point
├── kafka_demo.py               # Demo producer script
├── pytest.ini                  # Test configuration
└── test_api.py                 # Integration tests
```

## Environment Variables

```bash
DEBUG=false
ENVIRONMENT=docker
DATABASE_URL=postgresql+asyncpg://notification_user:notification_password@postgres:5432/notification_db
REDIS_URL=redis://redis:6379/0
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
SECRET_KEY=your-secret-key-here
```

## Development

### Run Tests

```bash
docker exec -it notification-api pytest test_api.py -v
```

### View Logs

```bash
# API logs (real-time)
docker-compose logs -f api

# Worker logs (real-time)
docker-compose logs -f worker

# Last 50 lines
docker-compose logs postgres -n 50
```

### Access Database

```bash
docker exec -it notification-postgres psql \
  -U notification_user \
  -d notification_db
```

## Future Enhancements

- [ ] Horizontal scaling with multiple worker instances
- [ ] Redis caching for frequently accessed notifications
- [ ] WebSocket support for real-time push notifications
- [ ] Message retry scheduling with exponential backoff
- [ ] Prometheus metrics & Grafana dashboards
- [ ] Distributed tracing with OpenTelemetry
- [ ] API rate limiting & authentication
- [ ] Bulk notification operations

## License

MIT License - See LICENSE file for details

## Contact

For questions or support, please open an issue on GitHub.

---

**Status**: Production Ready ✅  
**Last Updated**: May 31, 2026
