
from __future__ import annotations

import os

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from fastapi import (
    FastAPI,
    Header,
    HTTPException,
    Query
)

from pydantic import BaseModel, Field

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from database import (
    client,
    database,
    operations,
    counters,
    initialize_database,
    close_database
)


# ============================================================
# CONFIGURATION
# ============================================================

API_KEY = os.environ.get(
    "SYNC_API_KEY",
    "demo-key-change-me"
)


# ============================================================
# APPLICATION LIFESPAN
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    await initialize_database()

    # Verify database connectivity.
    await database.command("ping")

    yield

    await close_database()


app = FastAPI(
    title="IFEs Sync Server",
    version="3.0.0",
    lifespan=lifespan
)


# ============================================================
# MODELS
# ============================================================

class SyncOperation(BaseModel):
    operation_id: str
    action: str
    record_id: str
    data: dict[str, Any] = Field(default_factory=dict)

    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )


class PushRequest(BaseModel):
    client_id: str
    operations: list[SyncOperation] = Field(
        default_factory=list
    )


# ============================================================
# AUTHENTICATION
# ============================================================

def authenticate(
    x_api_key: str | None,
    x_client_id: str | None
):

    if x_api_key != API_KEY:
        raise HTTPException(
            status_code=401,
            detail="Invalid API key"
        )

    if not x_client_id:
        raise HTTPException(
            status_code=400,
            detail="Missing X-Client-ID header"
        )

    try:
        UUID(x_client_id)

    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="Invalid client ID"
        )

    return x_client_id


# ============================================================
# CHANGE ID GENERATION
# ============================================================

async def generate_change_id() -> int:
    """
    Generate a globally increasing change ID.

    MongoDB handles the increment atomically, so
    concurrent requests cannot receive the same ID.
    """

    result = await counters.find_one_and_update(
        {"_id": "change_id"},
        {"$inc": {"value": 1}},
        upsert=True,
        return_document=ReturnDocument.AFTER
    )

    return result["value"]


# ============================================================
# PUSH OPERATIONS
# ============================================================

@app.post("/sync/push")
async def push_operations(
    request: PushRequest,
    x_api_key: str | None = Header(default=None),
    x_client_id: str | None = Header(default=None)
):

    client_id = authenticate(
        x_api_key,
        x_client_id
    )

    if request.client_id != client_id:
        raise HTTPException(
            status_code=400,
            detail="Client ID mismatch"
        )

    accepted_operation_ids = []

    for operation in request.operations:

        # Validate operation ID.
        try:
            UUID(operation.operation_id)

        except ValueError:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid operation ID: {operation.operation_id}"
            )

        if not operation.action.strip():
            raise HTTPException(
                status_code=400,
                detail="Operation action cannot be empty"
            )

        if not operation.record_id.strip():
            raise HTTPException(
                status_code=400,
                detail="Record ID cannot be empty"
            )

        # Check whether this operation was already processed.
        existing = await operations.find_one(
            {
                "client_id": client_id,
                "operation_id": operation.operation_id
            },
            {"_id": 1}
        )

        if existing:
            accepted_operation_ids.append(
                operation.operation_id
            )
            continue

        change_id = await generate_change_id()

        document = {
            "change_id": change_id,
            "client_id": client_id,
            "origin_client_id": client_id,
            "operation_id": operation.operation_id,
            "action": operation.action,
            "record_id": operation.record_id,
            "data": operation.data,
            "created_at": operation.created_at,
            "received_at": datetime.now(timezone.utc)
        }

        try:
            await operations.insert_one(document)

        except DuplicateKeyError:
            # Another concurrent request may have inserted it.
            existing = await operations.find_one(
                {
                    "client_id": client_id,
                    "operation_id": operation.operation_id
                }
            )

            if not existing:
                raise HTTPException(
                    status_code=500,
                    detail="Could not save operation"
                )

        accepted_operation_ids.append(
            operation.operation_id
        )

    return {
        "success": True,
        "accepted_operation_ids": accepted_operation_ids
    }


# ============================================================
# PULL OPERATIONS
# ============================================================

@app.get("/sync/pull")
async def pull_operations(
    since: int = Query(default=0, ge=0),
    limit: int = Query(default=500, ge=1, le=1000),

    x_api_key: str | None = Header(default=None),
    x_client_id: str | None = Header(default=None)
):

    authenticate(
        x_api_key,
        x_client_id
    )

    cursor = operations.find(
        {
            "change_id": {"$gt": since}
        },
        {
            "_id": 0
        }
    ).sort(
        "change_id",
        1
    ).limit(limit + 1)

    available_changes = await cursor.to_list(
        length=limit + 1
    )

    has_more = len(available_changes) > limit

    changes = available_changes[:limit]

    # Convert MongoDB datetime objects to ISO strings.
    for change in changes:
        for field in ("created_at", "received_at"):
            if isinstance(change.get(field), datetime):
                change[field] = change[field].isoformat()

    next_cursor = (
        changes[-1]["change_id"]
        if changes
        else since
    )

    return {
        "success": True,
        "changes": changes,
        "next_cursor": next_cursor,
        "has_more": has_more
    }


# ============================================================
# HEALTH CHECK
# ============================================================

@app.get("/health")
async def health():

    await database.command("ping")

    return {
        "status": "online",
        "database": "connected"
    }


# ============================================================
# DEBUG
# ============================================================

@app.get("/sync/debug")
async def debug_changes(
    x_api_key: str | None = Header(default=None)
):

    if x_api_key != API_KEY:
        raise HTTPException(
            status_code=401,
            detail="Invalid API key"
        )

    total = await operations.count_documents({})

    cursor = operations.find(
        {},
        {"_id": 0}
    ).sort(
        "change_id",
        1
    ).limit(100)

    changes = await cursor.to_list(length=100)

    return {
        "total_changes": total,
        "changes": changes
    }
