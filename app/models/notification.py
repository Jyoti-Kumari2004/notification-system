"""
Notification SQLAlchemy model.

Represents a notification record in the database.
Uses UUID for IDs (horizontally scalable, collision-free across distributed systems).
JSONB stores flexible metadata without schema changes.
"""

from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import Boolean, DateTime, String, Text, UUID, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base
import uuid


class Notification(Base):
    """
    Notification model representing a notification message to a user.
    
    Attributes:
        id: UUID primary key, auto-generated
        user_id: UUID of the notification recipient (indexed for fast lookup)
        type: Notification type (e.g., "like", "message", "order_update", "follow")
        message: Human-readable notification text
        is_read: Whether the user has read this notification
        metadata: JSONB column storing extra data (sender_id, post_id, etc.)
        created_at: Timestamp when notification was created (UTC)
    """
    
    __tablename__ = "notifications"
    
    # Primary key: UUID for distributed systems scalability
    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        nullable=False,
    )
    
    # Recipient user ID (indexed for fast queries on "get all notifications for user X")
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,  # Critical for query performance
    )
    
    # Notification type for UI routing and filtering
    type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        index=True,  # Allow filtering by type
    )
    
    # Notification message content
    message: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )
    
    # Read status (default False, indexed for "unread count" queries)
    is_read: Mapped[bool] = mapped_column(
        Boolean,
        default=False,
        nullable=False,
        index=True,  # Critical for "get unread" queries
    )
    
    # Flexible data storage (JSONB for efficient partial queries)
    # Example: {"sender_id": "uuid", "post_id": "uuid", "amount": 99.99}
    data: Mapped[Optional[dict]] = mapped_column(
        JSONB,
        nullable=True,
        default=None,
    )
    
    # Timestamp (UTC, auto-set on insert)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        server_default=func.now(),
    )
    
    def __repr__(self) -> str:
        """String representation for debugging."""
        return (
            f"<Notification(id={self.id}, user_id={self.user_id}, "
            f"type={self.type}, is_read={self.is_read})>"
        )
