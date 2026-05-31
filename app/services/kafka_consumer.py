"""
Kafka consumer service for processing notification events.

This service:
1. Consumes events from "notification-events" topic
2. Validates and transforms events to Notification model
3. Checks for idempotency (skips if event_id already exists)
4. Persists to PostgreSQL on success
5. Forwards failures to DLQ topic after max retries
6. Commits offsets only after successful DB write
"""

import json
import logging
from typing import Optional
from datetime import datetime, timezone
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import async_session
from app.models.notification import Notification

logger = logging.getLogger(__name__)


class KafkaConsumerService:
    """
    Async Kafka consumer for event-driven notification creation.
    
    Features:
    - Validates events before processing
    - Idempotency check using event_id
    - Manual offset commits (only after success)
    - DLQ forwarding for failed messages
    - Per-event error tracking
    """
    
    def __init__(self):
        """Initialize consumer (not started yet)."""
        self.consumer: Optional[AIOKafkaConsumer] = None
        self.producer: Optional[AIOKafkaProducer] = None
        self.topic = "notification-events"
        self.group_id = "notification-workers"
        self.dlq_topic = "notification-events.dlq"
        self.max_retries = 3
    
    async def start(self) -> None:
        """
        Start the Kafka consumer and DLQ producer.
        
        Consumer joins group and begins consuming from "notification-events".
        Producer is used to forward failed messages to DLQ.
        """
        try:
            # Start consumer
            self.consumer = AIOKafkaConsumer(
                self.topic,
                bootstrap_servers=settings.kafka_bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset="earliest",  # Start from beginning if no offset
                enable_auto_commit=False,  # Manual commits (only after success)
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                max_poll_records=100,  # Batch size
                session_timeout_ms=30000,  # 30s rebalance timeout
            )
            await self.consumer.start()
            logger.info("✅ Kafka consumer started")
            
            # Start DLQ producer
            self.producer = AIOKafkaProducer(
                bootstrap_servers=settings.kafka_bootstrap_servers,
                client_id="notification-dlq-producer",
                acks="all",
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            await self.producer.start()
            logger.info("✅ DLQ producer started")
        
        except Exception as e:
            logger.error(f"❌ Failed to start consumer: {e}")
            raise
    
    async def stop(self) -> None:
        """Stop the consumer and producer gracefully."""
        if self.consumer:
            await self.consumer.stop()
            logger.info("✅ Kafka consumer stopped")
        if self.producer:
            await self.producer.stop()
            logger.info("✅ DLQ producer stopped")
    
    async def check_idempotency(
        self,
        event_id: str,
        db: AsyncSession,
    ) -> bool:
        """
        Check if event_id already exists in database.
        
        Returns:
            True if event_id already processed (skip), False if new
            
        Interview Note:
        - Idempotency prevents duplicate notifications if same event is processed twice.
        - Without this check, network retry could create 2 notifications for 1 event.
        - We store event_id in metadata and query for it.
        - At scale, could use Redis for faster lookups (cache layer).
        """
        
        # Query: Find notification with this event_id in metadata
        query = select(Notification).where(
            Notification.data["event_id"].astext == event_id
        )
        result = await db.execute(query)
        exists = result.scalar_one_or_none() is not None
        
        if exists:
            logger.warning(f"⚠️  Event {event_id} already processed, skipping")
        
        return exists
    
    async def validate_event(self, event: dict) -> bool:
        """
        Validate event shape and required fields.
        
        Returns:
            True if valid, False otherwise
        """
        required_fields = [
            "event_id",
            "event_type",
            "from_user_id",
            "to_user_id",
            "timestamp",
        ]
        
        for field in required_fields:
            if field not in event:
                logger.error(f"❌ Event missing required field: {field}")
                return False
        
        # Validate UUIDs
        try:
            UUID(event["from_user_id"])
            UUID(event["to_user_id"])
            UUID(event["event_id"])
        except (ValueError, TypeError):
            logger.error(f"❌ Event contains invalid UUID format")
            return False
        
        return True
    
    async def send_to_dlq(
        self,
        event: dict,
        error: str,
        attempt: int,
    ) -> None:
        """
        Forward failed event to Dead Letter Queue.
        
        DLQ message includes original event + error metadata for debugging.
        
        Args:
            event: Original event that failed
            error: Error message
            attempt: Retry attempt number
            
        Interview Note:
        - DLQ (Dead Letter Queue) is a holding area for messages that can't be processed.
        - Without DLQ, failed messages are either lost (data loss) or retry forever (infinite loop).
        - With DLQ, ops team can inspect failures and manually reprocess if needed.
        - Pattern: Try 3 times, then send to DLQ, alert ops, they investigate later.
        """
        
        dlq_message = {
            "original_event": event,
            "error": error,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "retry_attempts": attempt,
        }
        
        try:
            await self.producer.send_and_wait(
                self.dlq_topic,
                value=dlq_message,
                key=str(event.get("to_user_id")).encode("utf-8"),
            )
            logger.error(
                f"📤 Event {event.get('event_id')} forwarded to DLQ "
                f"after {attempt} retries"
            )
        except Exception as e:
            logger.error(f"❌ Failed to send to DLQ: {e}")
    
    async def process_message(
        self,
        event: dict,
        db: AsyncSession,
    ) -> bool:
        """
        Process a single event: validate, check idempotency, save to DB.
        
        Returns:
            True if processed successfully, False if should retry
            
        Interview Note:
        - Transaction isolation: AsyncSession.flush() sends to DB but doesn't commit.
        - On error before flush, transaction rolls back automatically.
        - On success, we manually commit offset (after this function returns).
        - Separating commit from processing ensures we never commit failed messages.
        """
        
        # 1. Validate event structure
        if not await self.validate_event(event):
            logger.error(f"❌ Event validation failed for {event.get('event_id')}")
            return False
        
        # 2. Check idempotency (already processed?)
        if await self.check_idempotency(event.get("event_id"), db):
            return True  # Already processed, no error, don't retry
        
        try:
            # 3. Transform event to Notification model
            notification = Notification(
                user_id=UUID(event["to_user_id"]),
                type=event["event_type"],
                message=f"Event from {event['from_user_id']}: {event['event_type']}",
                data={
                    **(event.get("data") or {}),
                    "event_id": event["event_id"],
                    "from_user_id": event["from_user_id"],
                },
            )
            
            # 4. Save to database
            db.add(notification)
            await db.flush()  # Write to transaction
            await db.commit()  # Commit to database
            
            logger.info(
                f"✅ Notification created from event {event['event_id']} "
                f"for user {event['to_user_id']}"
            )
            return True
        
        except Exception as e:
            logger.error(f"❌ Failed to process event: {e}")
            await db.rollback()
            return False
    
    async def consume_messages(self) -> None:
        """
        Main consumer loop: consume, process, commit.
        
        Runs indefinitely until stop() is called.
        
        Interview Note:
        - Manual offset commit pattern:
          1. Consume message
          2. Process message (validate, save to DB)
          3. On success: commit offset (tells broker "we processed this")
          4. On failure: don't commit, message stays in queue, will be reprocessed
          
        - Without manual commits, auto-commit could commit before processing.
          If crash happens between commit + DB save, message is lost.
          
        - With manual commits, commits only happen after DB confirms write.
          If crash happens, unprocessed messages stay in queue, get reprocessed on restart.
        """
        
        try:
            async for message in self.consumer:
                event = message.value
                attempt = 0
                success = False
                last_error = None
                
                # Retry loop: try up to max_retries times
                while attempt <= self.max_retries:
                    try:
                        # Get DB session for this message
                        async with async_session() as db:
                            success = await self.process_message(event, db)
                        
                        if success:
                            break  # Success, exit retry loop
                    
                    except Exception as e:
                        last_error = str(e)
                        attempt += 1
                        
                        if attempt <= self.max_retries:
                            logger.warning(
                                f"⚠️  Error processing event (attempt {attempt}/{self.max_retries}): {e}"
                            )
                        else:
                            logger.error(f"❌ All retries exhausted for event {event.get('event_id')}")
                
                # Handle retry exhaustion
                if not success or attempt > self.max_retries:
                    await self.send_to_dlq(event, last_error or "Unknown error", attempt)
                else:
                    # Success: commit offset only now
                    await self.consumer.commit()
                    logger.debug(f"✅ Offset committed for event {event.get('event_id')}")
        
        except Exception as e:
            logger.error(f"❌ Consumer loop error: {e}")
            raise


# Global instance
kafka_consumer = KafkaConsumerService()
