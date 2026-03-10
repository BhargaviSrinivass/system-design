import asyncio
import json
from aiokafka import AIOKafkaConsumer
from ingestion import Event
# Importing as a different name to avoid conflict with the local variable
from irrigation_service import IrrigationService as IrrigationLogic 
from sqlalchemy import create_engine, Column, String, Float
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
import uuid

# Kafka configurations
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC_NAME = "sensor.events"
CONSUMER_GROUP = "sensor_data_group"

# Database configurations - Updated to match docker-compose.yml 
DB_URL = "postgresql://agriadmin:agriadmin123@db_service:5432/agri_db"
engine = create_engine(DB_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# Database Model for the 'events' table
class EventModel(Base):
    __tablename__ = "events"
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    sensor_id = Column(String, nullable=False)
    temperature = Column(Float, nullable=False)

class KafkaEventConsumer:
    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
        self.bootstrap_servers = bootstrap_servers
        self.consumer = None

    async def start(self):
        """Initializes the Kafka Consumer and creates DB tables"""
        self.consumer = AIOKafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=self.bootstrap_servers,
            group_id=CONSUMER_GROUP,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="earliest",
        )
        await self.consumer.start()
        # Create the 'events' table if it doesn't exist yet
        Base.metadata.create_all(bind=engine)
        print("--- Processor Started: Watching for Kafka Messages ---", flush=True)

    async def process_events(self):
        """Listens to Kafka, saves to DB, and triggers Irrigation logic"""
        await self.start()
        try:
            async for msg in self.consumer:
                # 1. Parse the incoming Kafka message
                event_data = Event(**msg.value)
                print(f"Received from Kafka: {event_data.sensor_id}", flush=True)
                
                # 2. Save data to Postgres
                db = SessionLocal()
                try:
                    db_event = EventModel(
                        sensor_id=event_data.sensor_id, 
                        temperature=event_data.temperature
                    )
                    db.add(db_event)
                    db.commit()
                    print(f"Saved to DB: {event_data.sensor_id} ({event_data.temperature}°C)", flush=True)
                except Exception as e:
                    print(f"Database Error: {e}", flush=True)
                finally:
                    db.close()

                # 3. Hand off to Irrigation Service logic
                irrigation = IrrigationLogic()
                irrigation.create_irrigation_data(event_data)
        finally:
            if self.consumer:
                await self.consumer.stop()

if __name__ == "__main__":
    asyncio.run(KafkaEventConsumer().process_events())