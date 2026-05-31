"""
Worker process for consuming Kafka events and creating notifications.

This script runs the KafkaConsumerService indefinitely, processing events
from "notification-events" topic and creating notifications in PostgreSQL.

Handles graceful shutdown on SIGTERM/SIGINT:
- Stops consuming new messages
- Drains in-flight messages (finishes processing current batch)
- Closes database and Kafka connections
- Exits cleanly

Run with:
    python worker.py

Or via Docker:
    docker-compose up worker
"""

import asyncio
import signal
import logging
import sys
from pathlib import Path

# Add parent directory to path so we can import app
sys.path.insert(0, str(Path(__file__).parent))

from app.services.kafka_consumer import kafka_consumer
from app.database import init_db, close_db

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


class WorkerShutdownHandler:
    """Handles graceful shutdown on SIGTERM/SIGINT signals."""
    
    def __init__(self):
        """Initialize shutdown handler."""
        self.shutdown_event = asyncio.Event()
    
    def handle_signal(self, signum, frame):
        """
        Signal handler callback.
        
        Called when SIGTERM or SIGINT is received.
        Sets shutdown event to trigger graceful exit.
        """
        sig_name = signal.Signals(signum).name
        logger.warning(f"🛑 Received {sig_name}, initiating graceful shutdown...")
        self.shutdown_event.set()


async def run_worker():
    """
    Main worker coroutine.
    
    1. Initialize database
    2. Start Kafka consumer
    3. Consume messages until shutdown signal
    4. On shutdown: drain in-flight messages, close connections
    """
    
    shutdown_handler = WorkerShutdownHandler()
    
    # Register signal handlers (SIGTERM for docker, SIGINT for keyboard interrupt)
    signal.signal(signal.SIGTERM, shutdown_handler.handle_signal)
    signal.signal(signal.SIGINT, shutdown_handler.handle_signal)
    
    logger.info("🚀 Worker starting up...")
    
    try:
        # Initialize database
        logger.info("🔧 Initializing database...")
        await init_db()
        logger.info("✅ Database initialized")
        
        # Start Kafka consumer
        logger.info("🔧 Starting Kafka consumer...")
        await kafka_consumer.start()
        logger.info("✅ Kafka consumer started")
        
        logger.info("👂 Listening for events on 'notification-events' topic...")
        logger.info("   Press Ctrl+C to shutdown gracefully")
        
        # Create consumer task
        consumer_task = asyncio.create_task(kafka_consumer.consume_messages())
        
        # Create shutdown waiter task
        shutdown_task = asyncio.create_task(shutdown_handler.shutdown_event.wait())
        
        # Wait for either consumer error or shutdown signal
        done, pending = await asyncio.wait(
            [consumer_task, shutdown_task],
            return_when=asyncio.FIRST_COMPLETED,
        )
        
        # Determine which completed first
        if consumer_task in done:
            # Consumer task finished (unexpected error)
            try:
                await consumer_task
            except Exception as e:
                logger.error(f"❌ Consumer error: {e}")
                raise
        else:
            # Shutdown signal received
            logger.warning("⏳ Draining in-flight messages before exit...")
            
            # Cancel consumer task (will raise CancelledError)
            consumer_task.cancel()
            try:
                await consumer_task
            except asyncio.CancelledError:
                logger.info("✅ Consumer drained and stopped")
    
    except asyncio.CancelledError:
        logger.info("Worker cancelled")
    
    except Exception as e:
        logger.error(f"❌ Unexpected error in worker: {e}", exc_info=True)
        raise
    
    finally:
        logger.info("🛑 Cleaning up resources...")
        
        # Stop consumer (idempotent, safe to call even if already stopped)
        try:
            await kafka_consumer.stop()
        except Exception as e:
            logger.error(f"Error stopping consumer: {e}")
        
        # Close database
        try:
            await close_db()
        except Exception as e:
            logger.error(f"Error closing database: {e}")
        
        logger.info("✅ Cleanup complete. Worker exiting.")


async def main():
    """Entry point for worker process."""
    try:
        await run_worker()
    except KeyboardInterrupt:
        logger.info("Worker interrupted")
    except Exception as e:
        logger.error(f"❌ Worker fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    """
    Interview Note:
    - asyncio.run() creates an event loop and runs the worker coroutine.
    - All async operations (Kafka, database, signal handling) use this single loop.
    - Signal handlers set a flag (shutdown_event), which causes asyncio tasks to exit.
    - Unlike threads, signals in asyncio are safe—no race conditions.
    - Graceful shutdown gives in-flight messages time to finish before terminating.
    - Docker sends SIGTERM to PID 1 after ~30s. This worker should exit before then.
    """
    asyncio.run(main())
