import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import select

from app.models import OutboxEvent, Payment

API_KEY = "test-api-key-value"
HEADERS = {"X-API-Key": API_KEY, "Idempotency-Key": str(uuid.uuid4())}


def payment_payload(**overrides):
    base = {"amount": "100.50", "currency": "RUB", "description": "test payment"}
    return {**base, **overrides}


@pytest.mark.asyncio
async def test_missing_api_key_returns_401(async_client: AsyncClient):
    response = await async_client.post(
        "/api/v1/payments",
        json=payment_payload(),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_wrong_api_key_returns_401(async_client: AsyncClient):
    response = await async_client.post(
        "/api/v1/payments",
        json=payment_payload(),
        headers={"X-API-Key": "wrong-key", "Idempotency-Key": str(uuid.uuid4())},
    )
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_missing_idempotency_key_returns_422(async_client: AsyncClient):
    response = await async_client.post(
        "/api/v1/payments",
        json=payment_payload(),
        headers={"X-API-Key": API_KEY},
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_create_payment_returns_202(async_client: AsyncClient):
    ikey = str(uuid.uuid4())
    response = await async_client.post(
        "/api/v1/payments",
        json=payment_payload(),
        headers={"X-API-Key": API_KEY, "Idempotency-Key": ikey},
    )
    assert response.status_code == 202
    data = response.json()
    assert "id" in data
    assert data["status"] == "pending"
    assert "created_at" in data
    assert isinstance(data["amount"], str)
    assert data["amount"] == "100.50"


@pytest.mark.asyncio
async def test_duplicate_idempotency_key_returns_existing(async_client: AsyncClient):
    ikey = str(uuid.uuid4())
    headers = {"X-API-Key": API_KEY, "Idempotency-Key": ikey}

    r1 = await async_client.post("/api/v1/payments", json=payment_payload(), headers=headers)
    assert r1.status_code == 202
    payment_id = r1.json()["id"]

    r2 = await async_client.post("/api/v1/payments", json=payment_payload(), headers=headers)
    assert r2.status_code == 202
    assert r2.json()["id"] == payment_id


@pytest.mark.asyncio
async def test_get_payment_returns_full_detail(async_client: AsyncClient):
    ikey = str(uuid.uuid4())
    create_response = await async_client.post(
        "/api/v1/payments",
        json=payment_payload(webhook_url="https://example.com/hook"),
        headers={"X-API-Key": API_KEY, "Idempotency-Key": ikey},
    )
    assert create_response.status_code == 202
    payment_id = create_response.json()["id"]

    get_response = await async_client.get(
        f"/api/v1/payments/{payment_id}",
        headers={"X-API-Key": API_KEY},
    )
    assert get_response.status_code == 200
    data = get_response.json()
    assert data["id"] == payment_id
    assert data["currency"] == "RUB"
    assert data["idempotency_key"] == ikey
    assert data["webhook_url"] == "https://example.com/hook"


@pytest.mark.asyncio
async def test_get_nonexistent_payment_returns_404(async_client: AsyncClient):
    response = await async_client.get(
        f"/api/v1/payments/{uuid.uuid4()}",
        headers={"X-API-Key": API_KEY},
    )
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_outbox_row_written_atomically(async_client: AsyncClient, db_session):
    ikey = str(uuid.uuid4())
    response = await async_client.post(
        "/api/v1/payments",
        json=payment_payload(),
        headers={"X-API-Key": API_KEY, "Idempotency-Key": ikey},
    )
    assert response.status_code == 202
    payment_id = response.json()["id"]

    result = await db_session.execute(
        select(OutboxEvent).where(OutboxEvent.payment_id == uuid.UUID(payment_id))
    )
    outbox_event = result.scalars().first()
    assert outbox_event is not None
    assert outbox_event.status == "pending"
    assert "payment_id" in outbox_event.payload


@pytest.mark.asyncio
async def test_duplicate_request_does_not_create_second_outbox_row(
    async_client: AsyncClient, db_session
):
    ikey = str(uuid.uuid4())
    headers = {"X-API-Key": API_KEY, "Idempotency-Key": ikey}

    r1 = await async_client.post("/api/v1/payments", json=payment_payload(), headers=headers)
    assert r1.status_code == 202
    payment_id = r1.json()["id"]

    r2 = await async_client.post("/api/v1/payments", json=payment_payload(), headers=headers)
    assert r2.status_code == 202

    result = await db_session.execute(
        select(OutboxEvent).where(OutboxEvent.payment_id == uuid.UUID(payment_id))
    )
    outbox_rows = result.scalars().all()
    assert len(outbox_rows) == 1
