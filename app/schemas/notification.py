"""
Pydantic schemas for notification API validation and serialization.

Schemas separate API contracts from database models.
They provide type validation, documentation, and can transform data.
"""

from datetime import datetime
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, Field


class NotificationCreate(BaseModel):
    """
    Schema for creating a new notification.
    
    Used when receiving notification creation requests.
    Omits id and created_at (set by server).
    """
    
    user_id: UUID = Field(..., description="UUID of the notification recipient")
    type: str = Field(..., min_length=1, max_length=50, description="Type of notification (e.g., 'like', 'message')")
    message: str = Field(..., min_length=1, description="Notification message content")
    data: Optional[dict] = Field(
        default=None,
        description="Optional data (e.g., sender_id, post_id, amount)"
    )


class NotificationUpdate(BaseModel):
    """
    Schema for updating a notification (e.g., marking as read).
    
    Only allows updating is_read status and message in this phase.
    """
    
    is_read: Optional[bool] = Field(default=None, description="Mark notification as read/unread")
    message: Optional[str] = Field(default=None, min_length=1, description="Update message text")


class NotificationResponse(BaseModel):
    """
    Schema for API responses when returning a notification.
    
    Includes all fields: id, timestamps, read status.
    Used by GET endpoints.
    """
    
    id: UUID = Field(..., description="Notification UUID")
    user_id: UUID = Field(..., description="Recipient user UUID")
    type: str = Field(..., description="Notification type")
    message: str = Field(..., description="Notification message")
    is_read: bool = Field(..., description="Read status")
    data: Optional[dict] = Field(default=None, description="Extra data")
    created_at: datetime = Field(..., description="Creation timestamp (UTC)")
    
    model_config = {
        "from_attributes": True,  # Allow creating from ORM objects (Pydantic v2)
    }


class EventPayload(BaseModel):
    """
    Schema for incoming events that create notifications.
    
    Used by POST /events endpoint to accept events from other services.
    Example: A user likes a post → event sent here → notification created.
    """
    
    event_type: str = Field(
        ...,
        description="Type of event (e.g., 'post_liked', 'follow_requested', 'message_received')"
    )
    from_user_id: UUID = Field(..., description="UUID of the user who triggered the event")
    to_user_id: UUID = Field(..., description="UUID of the user who should receive the notification")
    data: Optional[dict] = Field(
        default=None,
        description="Optional event data (post_id, comment_id, etc.)"
    )
