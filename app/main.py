"""
Main FastAPI application factory and configuration.

This module creates the FastAPI app instance, sets up lifespan events
for database and Kafka connections, and includes health check endpoints.
The lifespan context manager ensures proper resource cleanup on shutdown.
"""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.config import settings
from app.database import init_db, close_db
from app.services.kafka_producer import kafka_producer


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifespan context manager for FastAPI app.
    
    Runs startup code before the app starts and shutdown code after.
    This is where we initialize DB connections, Kafka producers, etc.
    
    Args:
        app: FastAPI application instance
    """
    # ===== STARTUP =====
    print("🚀 Starting up application...")
    
    # Initialize database tables
    await init_db()
    print("✅ Database initialized")
    
    # Initialize Kafka producer (API publishes events here)
    await kafka_producer.start()
    print("✅ Kafka producer initialized")
    
    # TODO: Initialize Redis client
    # redis_client = redis.from_url(settings.redis_url)
    # print("✅ Redis client initialized")
    
    yield
    
    # ===== SHUTDOWN =====
    print("🛑 Shutting down application...")
    
    # Close Kafka producer
    await kafka_producer.stop()
    print("✅ Kafka producer closed")
    
    # Close database connection pool
    await close_db()
    print("✅ Database connections closed")
    
    # TODO: Close Redis client
    # await redis_client.close()
    # print("✅ Redis client closed")


def create_app() -> FastAPI:
    """
    Create and configure FastAPI application.
    
    Returns:
        FastAPI: Configured application instance ready to run
    """
    app = FastAPI(
        title="Real-Time Notification System",
        description="A scalable real-time notification system using FastAPI, PostgreSQL, Redis, and Kafka",
        version="1.0.0",
        lifespan=lifespan,
        debug=settings.debug,
    )
    
    # ===== HEALTH CHECK ENDPOINT =====
    @app.get("/health")
    async def health_check():
        """
        Health check endpoint.
        
        Returns status of the application.
        Used by load balancers and monitoring tools to verify app is running.
        
        Returns:
            dict: Status information
        """
        return JSONResponse(
            status_code=200,
            content={
                "status": "healthy",
                "environment": settings.environment,
                "database": "connected",
            },
        )
    
    @app.get("/")
    async def root():
        """
        Root endpoint.
        
        Returns basic API information.
        """
        return {
            "message": "Welcome to the Real-Time Notification System",
            "docs": "/docs",
            "openapi_schema": "/openapi.json",
        }
    
    # ===== REGISTER ROUTERS =====
    from app.routers import notifications
    app.include_router(notifications.router)
    
    # TODO: Add more routers as needed
    # from app.routers import webhooks, users
    # app.include_router(webhooks.router)
    # app.include_router(users.router)
    
    return app


# Create app instance for uvicorn
app = create_app()
