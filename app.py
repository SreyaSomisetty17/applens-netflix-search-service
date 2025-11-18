"""
Content search functionality
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer, KafkaConsumer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Search Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
CONTENT_CATALOG_SERVICE_URL = os.getenv("CONTENT_CATALOG_SERVICE_URL", "http://localhost:9005")
METADATA_SERVICE_URL = os.getenv("METADATA_SERVICE_URL", "http://localhost:9015")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-search-service", "status": "healthy", "port": 9007}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-search-service",
        "status": "healthy",
        "port": 9007,
        "version": "1.0.0"
    }



from threading import Thread

def consume_events():
    """Consume events from Kafka"""
    consumer = KafkaConsumer(
        *['content-events'],
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id='applens-netflix-search-service'
    )
    
    logger.info(f"Listening for events on topics: {', '.join(['content-events'])}")
    for message in consumer:
        event = message.value
        event_type = event.get("event_type")
        topic = message.topic
        logger.info(f"Received event: {event_type} from topic: {topic}")
        # Process event here

@app.on_event("startup")
def startup_event():
    """Start Kafka consumer on startup"""
    Thread(target=consume_events, daemon=True).start()
    logger.info("applens-netflix-search-service started. Consumer initialized.")



@app.get("/api/content")
def call_content():
    """Call applens-netflix-content-catalog-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{CONTENT_CATALOG_SERVICE_URL}/content")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-content-catalog-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-content-catalog-service unavailable")


@app.get("/api/search")
def call_search():
    """Call applens-netflix-metadata-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{METADATA_SERVICE_URL}/metadata/search")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-metadata-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-metadata-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9007)
