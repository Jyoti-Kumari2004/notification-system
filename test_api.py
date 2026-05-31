"""
Integration tests for notification API endpoints using httpx AsyncClient.

Tests all 5 endpoints with realistic sample data.
Run with: pytest test_api.py -v
"""

import pytest
from httpx import AsyncClient
from uuid import uuid4
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker

from app.main import app, create_app
from app.config import settings
from app.database import Base, get_db
from app.models.notification import Notification


# ===== FIXTURES =====

@pytest.fixture
async def test_db_session():
    """Create an in-memory SQLite database for testing."""
    
    # Use test database (you can modify this to use a real test DB)
    test_db_url = settings.database_url.replace("notification_db", "notification_db_test")
    
    # Create test engine
    engine = create_async_engine(test_db_url, echo=False)
    
    # Create tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    
    # Create session
    TestSession = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    
    async with TestSession() as session:
        yield session
    
    # Cleanup: drop all tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    
    await engine.dispose()


@pytest.fixture
async def test_app(test_db_session):
    """Create a test app with dependency overrides."""
    
    test_app = create_app()
    
    # Override the get_db dependency
    async def override_get_db():
        yield test_db_session
    
    test_app.dependency_overrides[get_db] = override_get_db
    yield test_app
    
    test_app.dependency_overrides.clear()


@pytest.fixture
async def client(test_app):
    """Create an AsyncClient for testing."""
    async with AsyncClient(app=test_app, base_url="http://test") as async_client:
        yield async_client


@pytest.fixture
def user_id():
    """Generate a test user ID."""
    return uuid4()


@pytest.fixture
def other_user_id():
    """Generate a different test user ID."""
    return uuid4()


@pytest.fixture
async def sample_notifications(test_db_session, user_id):
    """Create sample notifications for testing."""
    
    notifications = [
        Notification(
            user_id=user_id,
            type="like",
            message="Alice liked your post",
            is_read=False,
            data={"from_user_id": str(uuid4()), "post_id": "post-123"},
        ),
        Notification(
            user_id=user_id,
            type="message",
            message="You received a new message from Bob",
            is_read=False,
            data={"from_user_id": str(uuid4()), "message_id": "msg-456"},
        ),
        Notification(
            user_id=user_id,
            type="follow",
            message="Charlie started following you",
            is_read=True,
            data={"from_user_id": str(uuid4())},
        ),
        Notification(
            user_id=user_id,
            type="order_update",
            message="Your order has been shipped",
            is_read=False,
            data={"order_id": "order-789", "tracking": "TRK-123456"},
        ),
    ]
    
    for notif in notifications:
        test_db_session.add(notif)
    
    await test_db_session.flush()
    return notifications


# ===== TESTS =====

@pytest.mark.asyncio
async def test_get_all_notifications(client, user_id, sample_notifications):
    """
    Test GET /notifications/{user_id}
    
    Should return all notifications for a user, paginated and sorted by most recent.
    """
    
    response = await client.get(f"/notifications/{user_id}")
    
    assert response.status_code == 200
    data = response.json()
    
    assert len(data) == 4  # 4 sample notifications
    # Most recent should be first (order_update)
    assert data[0]["type"] == "order_update"
    assert data[0]["is_read"] == False
    
    # Check all expected fields exist
    assert "id" in data[0]
    assert "user_id" in data[0]
    assert "type" in data[0]
    assert "message" in data[0]
    assert "is_read" in data[0]
    assert "data" in data[0]
    assert "created_at" in data[0]


@pytest.mark.asyncio
async def test_get_notifications_with_pagination(client, user_id, sample_notifications):
    """
    Test GET /notifications/{user_id}?skip=X&limit=Y
    
    Should respect skip and limit query parameters.
    """
    
    # Get first 2 notifications
    response = await client.get(f"/notifications/{user_id}?skip=0&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 2
    
    # Get next 2 notifications
    response = await client.get(f"/notifications/{user_id}?skip=2&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 2
    
    # Get with high skip should return empty
    response = await client.get(f"/notifications/{user_id}?skip=100&limit=10")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 0


@pytest.mark.asyncio
async def test_get_unread_notifications(client, user_id, sample_notifications):
    """
    Test GET /notifications/{user_id}/unread
    
    Should return only unread notifications (is_read=False).
    From sample data: like, message, order_update are unread (3 total).
    """
    
    response = await client.get(f"/notifications/{user_id}/unread")
    
    assert response.status_code == 200
    data = response.json()
    
    assert len(data) == 3  # 3 unread notifications
    
    # Verify all are unread
    for notif in data:
        assert notif["is_read"] == False
    
    # Should not include the "follow" notification (which is read)
    types = [notif["type"] for notif in data]
    assert "follow" not in types


@pytest.mark.asyncio
async def test_mark_notification_as_read(client, sample_notifications):
    """
    Test PATCH /notifications/{notif_id}/read
    
    Should mark a single notification as read and return updated object.
    """
    
    notif_id = sample_notifications[0].id
    
    # Verify it's currently unread
    assert sample_notifications[0].is_read == False
    
    response = await client.patch(f"/notifications/{notif_id}/read")
    
    assert response.status_code == 200
    data = response.json()
    
    assert data["id"] == str(notif_id)
    assert data["is_read"] == True
    assert data["message"] == sample_notifications[0].message


@pytest.mark.asyncio
async def test_mark_notification_as_read_not_found(client):
    """
    Test PATCH /notifications/{notif_id}/read with non-existent ID
    
    Should return 404.
    """
    
    fake_id = uuid4()
    response = await client.patch(f"/notifications/{fake_id}/read")
    
    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()


@pytest.mark.asyncio
async def test_mark_all_notifications_as_read(client, user_id, sample_notifications):
    """
    Test PATCH /notifications/{user_id}/read-all
    
    Should mark all unread notifications as read for a user.
    From sample data: 3 unread, should update all 3.
    """
    
    response = await client.patch(f"/notifications/{user_id}/read-all")
    
    assert response.status_code == 200
    data = response.json()
    
    assert data["user_id"] == str(user_id)
    assert data["updated_count"] == 3  # 3 unread notifications
    assert "Marked 3 notifications as read" in data["message"]


@pytest.mark.asyncio
async def test_mark_all_notifications_as_read_no_unread(client, user_id, test_db_session):
    """
    Test PATCH /notifications/{user_id}/read-all when all are already read
    
    Should return 0 updated.
    """
    
    # Create a notification that's already read
    notif = Notification(
        user_id=user_id,
        type="test",
        message="Test message",
        is_read=True,
    )
    test_db_session.add(notif)
    await test_db_session.flush()
    
    response = await client.patch(f"/notifications/{user_id}/read-all")
    
    assert response.status_code == 200
    data = response.json()
    assert data["updated_count"] == 0


@pytest.mark.asyncio
async def test_create_notification_from_event(client, user_id, other_user_id):
    """
    Test POST /events
    
    Should accept an event payload and create a notification.
    """
    
    event_payload = {
        "event_type": "post_liked",
        "from_user_id": str(other_user_id),
        "to_user_id": str(user_id),
        "metadata": {
            "post_id": "post-123",
            "post_title": "Amazing Photo",
        },
    }
    
    response = await client.post("/notifications/events", json=event_payload)
    
    assert response.status_code == 200
    data = response.json()
    
    # Verify notification was created with correct data
    assert data["user_id"] == str(user_id)
    assert data["type"] == "post_liked"
    assert "A user liked your post" in data["message"]
    assert data["is_read"] == False
    assert data["metadata"]["from_user_id"] == str(other_user_id)
    assert data["metadata"]["post_id"] == "post-123"
    assert "id" in data
    assert "created_at" in data


@pytest.mark.asyncio
async def test_create_notification_from_event_follow(client, user_id, other_user_id):
    """
    Test POST /events with follow event type
    
    Should create notification with follow-specific message.
    """
    
    event_payload = {
        "event_type": "follow_requested",
        "from_user_id": str(other_user_id),
        "to_user_id": str(user_id),
        "metadata": None,
    }
    
    response = await client.post("/notifications/events", json=event_payload)
    
    assert response.status_code == 200
    data = response.json()
    
    assert data["type"] == "follow_requested"
    assert "Someone wants to follow you" in data["message"]


@pytest.mark.asyncio
async def test_create_notification_from_event_unknown_type(client, user_id, other_user_id):
    """
    Test POST /events with unknown event type
    
    Should still create notification with generic message.
    """
    
    event_payload = {
        "event_type": "custom_event",
        "from_user_id": str(other_user_id),
        "to_user_id": str(user_id),
    }
    
    response = await client.post("/notifications/events", json=event_payload)
    
    assert response.status_code == 200
    data = response.json()
    
    assert data["type"] == "custom_event"
    assert "You have a new custom_event" in data["message"]


@pytest.mark.asyncio
async def test_get_empty_notifications(client):
    """
    Test GET /notifications/{user_id} for user with no notifications
    
    Should return empty list.
    """
    
    user_with_no_notifs = uuid4()
    response = await client.get(f"/notifications/{user_with_no_notifs}")
    
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 0


# ===== EDGE CASES & VALIDATION TESTS =====

@pytest.mark.asyncio
async def test_invalid_limit_parameter(client, user_id):
    """Test that limit > 100 is rejected."""
    
    response = await client.get(f"/notifications/{user_id}?limit=101")
    
    # FastAPI should reject with 422 for invalid query param
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_negative_skip_parameter(client, user_id):
    """Test that negative skip is rejected."""
    
    response = await client.get(f"/notifications/{user_id}?skip=-1")
    
    # FastAPI should reject with 422 for invalid query param
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_invalid_uuid_format(client):
    """Test that invalid UUID in path is rejected."""
    
    response = await client.get("/notifications/not-a-uuid")
    
    # FastAPI should reject with 422 for invalid UUID
    assert response.status_code == 422
