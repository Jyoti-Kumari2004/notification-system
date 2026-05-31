"""
Business logic services package.

Contains service classes that handle core business logic.
Services interact with database, Kafka, Redis, and external APIs.
"""

from app.services.kafka_producer import kafka_producer
from app.services.kafka_consumer import kafka_consumer

__all__ = ["kafka_producer", "kafka_consumer"]
