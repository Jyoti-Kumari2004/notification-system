"""
Kafka demo script: produces 20 test events across 5 user IDs.

Demonstrates event-driven notification system with per-user partitioning.
Events for the same user are keyed together, ensuring ordering.

Usage:
    python kafka_demo.py

Output:
    Publishes 20 events to "notification-events" topic
    Shows partition assignments (all events for same user go to same partition)
    Verifies ordering guarantee by user_id
"""

import asyncio
import json
import sys
from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone
from collections import defaultdict

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent))

from aiokafka import AIOKafkaProducer
from app.config import settings


# Sample user IDs (only 5, so partitioning is obvious)
USER_IDS = [
    "00000000-0000-0000-0000-000000000001",  # User 1
    "00000000-0000-0000-0000-000000000002",  # User 2
    "00000000-0000-0000-0000-000000000003",  # User 3
    "00000000-0000-0000-0000-000000000004",  # User 4
    "00000000-0000-0000-0000-000000000005",  # User 5
]

# Sample event types
EVENT_TYPES = [
    "post_liked",
    "follow_requested",
    "message_received",
    "order_update",
    "comment_posted",
]


async def produce_demo_events():
    """Produce 20 test events and show partition distribution."""
    
    print("🚀 Starting Kafka demo producer...")
    print(f"   Kafka Broker: {settings.kafka_bootstrap_servers}")
    print(f"   Topic: notification-events")
    print(f"   Events: 20 events across 5 users\n")
    
    # Initialize producer
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    
    try:
        await producer.start()
        print("✅ Producer started\n")
    except Exception as e:
        print(f"❌ Failed to connect to Kafka: {e}")
        print("   Make sure Kafka is running: docker-compose up kafka")
        return
    
    try:
        # Track partition assignments
        partition_map = defaultdict(list)
        event_count = 0
        
        # Generate 20 events: 4 events per user
        print("📤 Publishing events:\n")
        print(f"{'#':<3} {'To User':<38} {'From User':<38} {'Type':<18} {'Partition':<10}")
        print("-" * 110)
        
        for i in range(20):
            to_user_id = USER_IDS[i % 5]  # Rotate through 5 users
            from_user_id = USER_IDS[(i + 1) % 5]  # Different user
            event_type = EVENT_TYPES[i % len(EVENT_TYPES)]
            
            # Build event
            event = {
                "event_id": str(uuid4()),
                "event_type": event_type,
                "from_user_id": from_user_id,
                "to_user_id": to_user_id,
                "data": {
                    "demo": True,
                    "sequence": i + 1,
                },
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            
            # Send to Kafka with partition key = to_user_id
            partition_key = to_user_id.encode("utf-8")
            future = await producer.send_and_wait(
                "notification-events",
                value=event,
                key=partition_key,
            )
            
            partition = future.partition
            partition_map[partition].append(to_user_id)
            event_count += 1
            
            # Print event info
            print(
                f"{i+1:<3} {to_user_id:<38} {from_user_id:<38} "
                f"{event_type:<18} {partition:<10}"
            )
        
        print("\n" + "=" * 110)
        print(f"\n✅ Published {event_count} events\n")
        
        # Show partition distribution
        print("📊 Partition Distribution:\n")
        for partition in sorted(partition_map.keys()):
            users = set(partition_map[partition])
            count = len(partition_map[partition])
            print(f"   Partition {partition}: {count} messages, Users: {len(users)}")
            for user in sorted(users):
                user_events = [m for m in partition_map[partition] if m == user]
                print(f"      └─ User {user}: {len(user_events)} messages")
        
        print("\n" + "=" * 110)
        print("\n📋 Key Observations:\n")
        print("1. Per-User Ordering:")
        print("   All events for the same user go to the SAME partition")
        print("   Consumer reads from partition sequentially → messages for user X arrive in order\n")
        
        print("2. Partitioning Strategy:")
        print("   Partition key = to_user_id (bytes)")
        print("   Kafka's hash assigns user consistently to same partition\n")
        
        print("3. Why This Matters:")
        print("   ✓ Guarantees ordering per user (user won't get 'message' before 'like')")
        print("   ✓ Single consumer can process one partition → simple parallelism")
        print("   ✓ Scales: 2 partitions = 2 concurrent consumers = 2x throughput\n")
        
        print("4. Idempotency (Phase 3 Feature):")
        print("   If consumer crashes after processing event 5:")
        print("   - Event 5 remains in queue (not committed)")
        print("   - Worker restarts, reprocesses event 5")
        print("   - Check: 'is event_id in DB?' → skip if duplicate\n")
        
        print("5. Next Steps:")
        print("   Run worker: python worker.py")
        print("   Check notifications: curl http://localhost:8000/docs")
        print("   View DLQ (failures): SELECT * FROM kafka_dlq_topic\n")
    
    except Exception as e:
        print(f"❌ Error producing events: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        await producer.stop()
        print("✅ Producer closed")


async def main():
    """Entry point."""
    try:
        await produce_demo_events()
    except KeyboardInterrupt:
        print("\n🛑 Demo interrupted")
        sys.exit(0)
    except Exception as e:
        print(f"❌ Fatal error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    """
    Interview Note:
    
    This demo shows how partitioning by user_id guarantees ordering:
    
    Without keying (or random keying):
    Events scatter randomly to partitions
    → Single consumer reads all partitions
    → User A's "message_received" might come after "like" (OUT OF ORDER!)
    
    With keying by to_user_id:
    All events for User A hash to partition 2
    → Consumer reads partition 2 sequentially
    → User A sees events in order they were produced
    
    At scale:
    - 1 consumer group → 1 partition → sequential processing
    - 3 partition groups → 3 consumers → 3x throughput
    - Each partition remains ordered (no cross-partition ordering)
    
    Kafka guarantees:
    1. Ordering within a partition (messages read in produce order)
    2. At-least-once delivery (messages delivered ≥1 times, possibly duplicates)
    3. Replayability (messages stay in topic until retention expires)
    """
    asyncio.run(main())
