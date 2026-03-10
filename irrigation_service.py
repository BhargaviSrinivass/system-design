import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI
from ingestion import Event

# Add this lifespan to start the background worker
@asynccontextmanager
async def lifespan(app: FastAPI):
    from processor import KafkaEventConsumer
    consumer = KafkaEventConsumer()
    asyncio.create_task(consumer.process_events())
    yield

app = FastAPI(lifespan=lifespan)

class IrrigationService:
    def create_irrigation_data(self, event: Event):
        if event.temperature > 30:
            print(f"Irrigation process initiated: {event.sensor_id}", flush=True)
        else:
            print(f"Temp normal: {event.temperature}", flush=True)