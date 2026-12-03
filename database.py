
import os

from dotenv import load_dotenv
from pymongo import AsyncMongoClient, ASCENDING

load_dotenv()

MONGO_URI = os.environ["MONGO_URI"]

client = AsyncMongoClient(MONGO_URI)

database = client["ifes_sync"]

operations = database["sync_operations"]
counters = database["sync_counters"]


async def initialize_database():
    """Create the required MongoDB indexes."""

    await operations.create_index(
        [
            ("client_id", ASCENDING),
            ("operation_id", ASCENDING)
        ],
        unique=True
    )

    await operations.create_index(
        [("change_id", ASCENDING)],
        unique=True
    )


async def close_database():
    await client.close()
