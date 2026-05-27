"""Tests for DATA-01 (Payment model) and DATA-02 (OutboxEvent model)."""

import uuid
from decimal import Decimal

import pytest
from sqlalchemy import inspect


@pytest.mark.asyncio
async def test_payment_table_columns(test_engine):
    """DATA-01: payments table has all required columns."""
    async with test_engine.connect() as conn:
        columns = await conn.run_sync(
            lambda sync_conn: {
                col["name"]: col
                for col in inspect(sync_conn).get_columns("payments")
            }
        )
    required = {
        "id",
        "amount",
        "currency",
        "description",
        "metadata",
        "status",
        "idempotency_key",
        "webhook_url",
        "created_at",
        "processed_at",
    }
    assert required.issubset(
        columns.keys()
    ), f"Missing columns: {required - columns.keys()}"


@pytest.mark.asyncio
async def test_payment_idempotency_key_unique(test_engine):
    """DATA-01: idempotency_key has UNIQUE constraint."""
    async with test_engine.connect() as conn:
        indexes = await conn.run_sync(
            lambda sync_conn: inspect(sync_conn).get_unique_constraints("payments")
        )
    unique_cols = [col for idx in indexes for col in idx["column_names"]]
    assert (
        "idempotency_key" in unique_cols
    ), "idempotency_key must have UNIQUE constraint"


@pytest.mark.asyncio
async def test_outbox_table_columns(test_engine):
    """DATA-02: outbox table has all required columns."""
    async with test_engine.connect() as conn:
        columns = await conn.run_sync(
            lambda sync_conn: {
                col["name"]: col
                for col in inspect(sync_conn).get_columns("outbox")
            }
        )
    required = {"id", "payment_id", "payload", "status", "created_at", "processed_at"}
    assert required.issubset(
        columns.keys()
    ), f"Missing columns: {required - columns.keys()}"


@pytest.mark.asyncio
async def test_outbox_fk_to_payments(test_engine):
    """DATA-02: outbox.payment_id is FK to payments.id with CASCADE."""
    async with test_engine.connect() as conn:
        fks = await conn.run_sync(
            lambda sync_conn: inspect(sync_conn).get_foreign_keys("outbox")
        )
    assert len(fks) == 1, "outbox must have exactly one FK"
    fk = fks[0]
    assert fk["referred_table"] == "payments"
    assert fk["referred_columns"] == ["id"]
    assert fk["options"].get("ondelete", "").upper() == "CASCADE"


@pytest.mark.asyncio
async def test_payment_orm_create(db_session):
    """DATA-01: ORM can create a Payment and access id after commit."""
    from app.models import Payment

    payment = Payment(
        amount=Decimal("100.50"),
        currency="RUB",
        idempotency_key=str(uuid.uuid4()),
        status="pending",
    )
    db_session.add(payment)
    await db_session.commit()
    # Must not raise DetachedInstanceError (expire_on_commit=False)
    assert payment.id is not None
    assert isinstance(payment.id, uuid.UUID)
