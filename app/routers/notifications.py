"""
API router for notification endpoints.

Handles all notification-related HTTP requests.
Uses async/await for non-blocking database operations.
"""

import uuid
from datetime import datetime, timezone
from uuid import UUID
from typing import List

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models.notification import Notification
from app.schemas.notification import (
    EventPayload,
    NotificationCreate,
    NotificationResponse,
    NotificationUpdate,
)
from app.services.kafka_producer import kafka_producer


router = APIRouter(prefix="/notifications", tags=["notifications"])


# ===== GET: All Notifications (with Pagination) =====
@router.get("/{user_id}", response_model=List[NotificationResponse])
async def get_notifications(
    user_id: UUID,
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(10, ge=1, le=100, description="Number of records to return"),
    db: AsyncSession = Depends(get_db),
) -> List[NotificationResponse]:
    """
    Get all notifications for a user (paginated).
    
    Query Parameters:
        skip: Pagination offset (default 0)
        limit: Records per page, max 100 (default 10)
    
    Returns:
        List of notifications ordered by most recent first
        
    Raises:
        HTTPException 404: If user has no notifications (empty list is OK)
    """
    
    # Query: SELECT * FROM notifications WHERE user_id = ? ORDER BY created_at DESC
    query = (
        select(Notification)
        .where(Notification.user_id == user_id)
        .order_by(Notification.created_at.desc())
        .offset(skip)
        .limit(limit)
    )
    
    result = await db.execute(query)
    notifications = result.scalars().all()
    
    return notifications


# ===== GET: Unread Notifications =====
@router.get("/{user_id}/unread", response_model=List[NotificationResponse])
async def get_unread_notifications(
    user_id: UUID,
    skip: int = Query(0, ge=0),
    limit: int = Query(10, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
) -> List[NotificationResponse]:
    """
    Get unread notifications for a user.
    
    Same pagination as get_notifications but filters is_read=False.
    Useful for showing notification badge count or "new alerts" section.
    """
    
    query = (
        select(Notification)
        .where(
            and_(
                Notification.user_id == user_id,
                Notification.is_read == False,  # noqa: E712
            )
        )
        .order_by(Notification.created_at.desc())
        .offset(skip)
        .limit(limit)
    )
    
    result = await db.execute(query)
    notifications = result.scalars().all()
    
    return notifications


# ===== PATCH: Mark One Notification as Read =====
@router.patch("/{notif_id}/read", response_model=NotificationResponse)
async def mark_as_read(
    notif_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> NotificationResponse:
    """
    Mark a specific notification as read.
    
    Path Parameters:
        notif_id: UUID of the notification to mark as read
    
    Returns:
        Updated notification object
    
    Raises:
        HTTPException 404: If notification not found
    """
    
    # Fetch the notification
    query = select(Notification).where(Notification.id == notif_id)
    result = await db.execute(query)
    notification = result.scalar_one_or_none()
    
    if not notification:
        raise HTTPException(
            status_code=404,
            detail=f"Notification {notif_id} not found",
        )
    
    # Update is_read to True
    notification.is_read = True
    await db.flush()  # Flush to get any database-level changes
    
    return notification


# ===== PATCH: Mark All Notifications as Read =====
@router.patch("/{user_id}/read-all", response_model=dict)
async def mark_all_as_read(
    user_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> dict:
    """
    Mark all notifications for a user as read.
    
    Useful for "mark all as read" button in UI.
    
    Returns:
        Count of updated notifications
    """
    
    # UPDATE notifications SET is_read = True WHERE user_id = ? AND is_read = False
    query = (
        update(Notification)
        .where(
            and_(
                Notification.user_id == user_id,
                Notification.is_read == False,  # noqa: E712
            )
        )
        .values(is_read=True)
    )
    
    result = await db.execute(query)
    updated_count = result.rowcount
    
    return {
        "user_id": str(user_id),
        "updated_count": updated_count,
        "message": f"Marked {updated_count} notifications as read",
    }


# ===== POST: Accept Events (Publish to Kafka) =====
@router.post("/events", response_model=dict)
async def create_from_event(event: EventPayload) -> dict:
    """
    Publish an event to Kafka for asynchronous processing.
    
    Instead of creating a notification immediately, this endpoint publishes
    the event to the "notification-events" Kafka topic. The worker process
    consumes these events and creates notifications in PostgreSQL.
    
    This provides:
    - Decoupling: API responds quickly without waiting for DB
    - Async processing: Batch multiple events, optimize DB writes
    - Replay capability: If worker crashes, messages remain in Kafka
    - Ordering guarantee: All events for a user go to the same partition
    
    Request Body:
        event_type: Event type (e.g., "post_liked", "follow_requested")
        from_user_id: UUID of the action initiator
        to_user_id: UUID of the recipient (determines partition key)
        metadata: Optional extra data
    
    Returns:
        Acknowledgment with event_id and timestamp
        
    Interview Note:
    - Fast API response: Returns immediately after Kafka acks, not after DB write
    - Idempotent event_id: Kafka message broker assigns this; consumer checks it
    - Per-user ordering: All events for to_user_id go to same partition
      (because they're keyed by to_user_id). Single consumer reads sequentially.
    - Async processing model allows batching: Worker could INSERT 100 at once
      instead of 100 separate inserts. Better throughput.
    """
    
    # Generate event ID for idempotency
    event_id = str(uuid.uuid4())
    timestamp = datetime.now(timezone.utc).isoformat()
    
    # Build Kafka event message
    kafka_event = {
        "event_id": event_id,
        "event_type": event.event_type,
        "from_user_id": str(event.from_user_id),
        "to_user_id": str(event.to_user_id),
        "data": event.data or {},
        "timestamp": timestamp,
    }
    
    # Publish to Kafka
    try:
        await kafka_producer.publish_event(kafka_event)
        
        return {
            "status": "accepted",
            "event_id": event_id,
            "timestamp": timestamp,
            "message": "Event published to Kafka, will be processed asynchronously",
        }
    
    except Exception as e:
        raise HTTPException(
            status_code=503,
            detail=f"Failed to publish event to Kafka: {str(e)}",
        )
