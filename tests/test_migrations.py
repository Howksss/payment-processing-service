"""Tests for DATA-03: Alembic migration creates correct schema."""

import pytest
from sqlalchemy import text


@pytest.mark.asyncio
async def test_payments_table_exists(test_engine):
    """DATA-03: payments table created by migration."""
    async with test_engine.connect() as conn:
        result = await conn.execute(text("SELECT to_regclass('public.payments')"))
        assert result.scalar() is not None, "payments table must exist"


@pytest.mark.asyncio
async def test_outbox_table_exists(test_engine):
    """DATA-03: outbox table created by migration."""
    async with test_engine.connect() as conn:
        result = await conn.execute(text("SELECT to_regclass('public.outbox')"))
        assert result.scalar() is not None, "outbox table must exist"


@pytest.mark.asyncio
async def test_metadata_column_is_jsonb(test_engine):
    """DATA-03: payments.metadata column type is JSONB (not JSON)."""
    async with test_engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT data_type, udt_name FROM information_schema.columns "
                "WHERE table_name='payments' AND column_name='metadata'"
            )
        )
        row = result.fetchone()
        assert row is not None
        assert row.udt_name == "jsonb", f"metadata must be jsonb, got {row.udt_name}"


@pytest.mark.asyncio
async def test_amount_column_is_numeric(test_engine):
    """DATA-03: payments.amount is NUMERIC(12,2)."""
    async with test_engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT numeric_precision, numeric_scale FROM information_schema.columns "
                "WHERE table_name='payments' AND column_name='amount'"
            )
        )
        row = result.fetchone()
        assert row is not None
        assert row.numeric_precision == 12
        assert row.numeric_scale == 2
