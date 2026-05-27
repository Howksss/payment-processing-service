import pytest
from sqlalchemy import text


@pytest.mark.asyncio
async def test_payments_table_exists(test_engine):
    async with test_engine.connect() as conn:
        result = await conn.execute(text("SELECT to_regclass('public.payments')"))
        assert result.scalar() is not None


@pytest.mark.asyncio
async def test_outbox_table_exists(test_engine):
    async with test_engine.connect() as conn:
        result = await conn.execute(text("SELECT to_regclass('public.outbox')"))
        assert result.scalar() is not None


@pytest.mark.asyncio
async def test_metadata_column_is_jsonb(test_engine):
    async with test_engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT data_type, udt_name FROM information_schema.columns "
                "WHERE table_name='payments' AND column_name='metadata'"
            )
        )
        row = result.fetchone()
        assert row is not None
        assert row.udt_name == "jsonb"


@pytest.mark.asyncio
async def test_amount_column_is_numeric(test_engine):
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
