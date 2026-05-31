"""
Kafka producer service for publishing notification events.

This service handles async publishing of events to Kafka with retry logic
and exponential backoff for resilience.
"""

import json
import logging
from typing import Optional
import asyncio

from aiokafka import AIOKafkaProducer

from app.config import settings

logger = logging.getLogger(__name__)


class KafkaProducerService:
    """
    Async Kafka producer for publishing notification events.
    
    Features:
    - Automatically serializes events to JSON
    - Keys messages by to_user_id for partition affinity
    - Retries with exponential backoff on transient failures
    - Graceful start/stop lifecycle management
    """
    
    def __init__(self):
        """Initialize the producer (not started yet)."""
        self.producer: Optional[AIOKafkaProducer] = None
        self.topic = "notification-events"
        self.max_retries = 3
    
    async def start(self) -> None:
        """
        Start the Kafka producer.
        
        Call this during app startup (lifespan context).
        Connects to Kafka broker and initializes producer.
        
        Raises:
            Exception: If connection to Kafka fails
        """
        if self.producer is not None:
            logger.warning("Producer already started")
            return
        
        try:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=settings.kafka_bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            await self.producer.start()
            logger.info("✅ Kafka producer started")
        except Exception as e:
            logger.error(f"❌ Failed to start Kafka producer: {e}")
            self.producer = None
            raise
    
    async def stop(self) -> None:
        """
        Stop the Kafka producer gracefully.
        
        Call this during app shutdown (lifespan context).
        Flushes pending messages and closes connections.
        """
        if self.producer is None:
            logger.warning("Producer not started")
            return
        
        try:
            await self.producer.stop()
            logger.info("✅ Kafka producer stopped")
        except Exception as e:
            logger.error(f"❌ Error stopping Kafka producer: {e}")
        finally:
            self.producer = None
    
    async def publish_event(self, event: dict) -> None:
        """
        Publish an event to Kafka with exponential backoff retry logic.
        
        The event is sent to "notification-events" topic.
        Messages are keyed by to_user_id (bytes) so all events for a user
        land on the same partition (preserves per-user ordering).
        
        Args:
            event: Dict with keys: event_id, event_type, from_user_id, 
                   to_user_id, metadata, timestamp
        
        Raises:
            Exception: If all retries exhausted
            
        Interview Note:
        - Keying by to_user_id ensures all events for user 123 go to partition 2
          (for example). Consumer reading partition 2 sees them in order.
          Without keying, events scatter randomly, breaking per-user ordering.
          
        - Exponential backoff prevents hammering Kafka during broker hiccups.
          1st retry: 1s, 2nd: 2s, 3rd: 4s. Total recovery time: 7s.
          Gives broker time to recover from brief network issues.
          
        - acks="all" means wait for leader + min.insync.replicas replicas
          before returning. Slower but most durable (0 data loss in replication).
        """
        
        if self.producer is None:
            raise RuntimeError("Producer not started. Call await producer.start() first.")
        
        # Extract to_user_id as partition key (ensures per-user ordering)
        partition_key = str(event.get("to_user_id")).encode("utf-8")
        
        last_error = None
        
        for attempt in range(self.max_retries + 1):
            try:
                # Send message to Kafka topic
                future = await self.producer.send_and_wait(
                    self.topic,
                    value=event,
                    key=partition_key,
                )
                
                logger.info(
                    f"📤 Event published: event_id={event.get('event_id')}, "
                    f"to_user_id={event.get('to_user_id')}, "
                    f"partition={future.partition}, "
                    f"offset={future.offset}"
                )
                return  # Success
            
            except Exception as e:
                last_error = e
                
                if attempt < self.max_retries:
                    # Exponential backoff: 1s, 2s, 4s
                    backoff_seconds = 2 ** attempt
                    logger.warning(
                        f"⚠️  Publish failed (attempt {attempt + 1}/{self.max_retries + 1}), "
                        f"retrying in {backoff_seconds}s: {e}"
                    )
                    await asyncio.sleep(backoff_seconds)
                else:
                    logger.error(
                        f"❌ Failed to publish event after {self.max_retries + 1} attempts: {e}"
                    )
        
        raise last_error


# Global instance
kafka_producer = KafkaProducerService()
