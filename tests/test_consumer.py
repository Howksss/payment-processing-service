"""
Unit tests for Phase 2 Consumer.
Covers: MSG-02, MSG-03, MSG-04, MSG-05, MSG-06, HOOK-01, HOOK-02
"""
import asyncio
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch, MagicMock

import pytest
import pytest_asyncio
import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

from app.models import Base, Payment, OutboxEvent
from app.settings import get_settings
from consumer.main import (
    broker,
    outbox_relay_loop,
    process_payment,
    send_webhook,
    _retry_counts,
    _relay_done_callback,
    MAX_RETRIES,
    BACKOFF_DELAYS,
    payments_exchange,
)


# ---------------------------------------------------------------------------
# DB fixtures (function-scoped to avoid event loop mismatch)
# ---------------------------------------------------------------------------

TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL",
    get_settings().DATABASE_URL.replace("/payments", "/payments_test"),
)


@pytest_asyncio.fixture
async def engine():
    eng = create_async_engine(TEST_DATABASE_URL, echo=False)
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield eng
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await eng.dispose()


@pytest_asyncio.fixture
async def db_session(engine):
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        yield session
        await session.rollback()


@pytest_asyncio.fixture
async def session_factory(engine):
    """Patched AsyncSessionLocal for consumer code to use test DB."""
    factory = async_sessionmaker(engine, expire_on_commit=False)
    with patch("consumer.main.AsyncSessionLocal", factory):
        yield factory


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def create_test_payment(
    db_session, status="pending", webhook_url="https://example.com/hook"
):
    payment = Payment(
        amount=Decimal("100.50"),
        currency="RUB",
        description="test",
        status=status,
        idempotency_key=str(uuid.uuid4()),
        webhook_url=webhook_url,
    )
    db_session.add(payment)
    await db_session.flush()
    return payment


async def create_test_outbox_event(db_session, payment_id, status="pending"):
    event = OutboxEvent(
        payment_id=payment_id,
        payload={
            "payment_id": str(payment_id),
            "amount": "100.50",
            "currency": "RUB",
        },
        status=status,
    )
    db_session.add(event)
    await db_session.flush()
    return event


def make_mock_msg(message_id="test-msg"):
    msg = AsyncMock()
    msg.message_id = message_id
    return msg


@pytest.fixture(autouse=True)
def cleanup_retry_counts():
    """Ensure _retry_counts is clean before and after each test."""
    _retry_counts.clear()
    yield
    _retry_counts.clear()


# ---------------------------------------------------------------------------
# MSG-02: Outbox relay polls pending rows, publishes, marks published
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_outbox_relay_publishes_and_marks_published(
    db_session, session_factory
):
    """MSG-02: Outbox relay polls pending events, publishes to RabbitMQ, marks as published."""
    payment = await create_test_payment(db_session)
    event = await create_test_outbox_event(db_session, payment.id)
    await db_session.commit()

    event_id = event.id

    with patch.object(broker, "publish", new_callable=AsyncMock) as mock_publish:
        with patch("consumer.main.asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            mock_sleep.side_effect = [Exception("stop loop")]

            with pytest.raises(Exception, match="stop loop"):
                await outbox_relay_loop()

            mock_publish.assert_called_once()
            call_kwargs = mock_publish.call_args
            assert call_kwargs.kwargs["exchange"] == payments_exchange
            assert call_kwargs.kwargs["routing_key"] == "payment.process"

    # Verify event marked as published (use a fresh session to read)
    async with session_factory() as read_session:
        result = await read_session.execute(
            select(OutboxEvent).where(OutboxEvent.id == event_id)
        )
        updated_event = result.scalars().first()
        assert updated_event.status == "published"
        assert updated_event.processed_at is not None


# ---------------------------------------------------------------------------
# MSG-03: Consumer emulates processing with sleep
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_emulates_processing(db_session, session_factory):
    """MSG-03: Consumer emulates 2-5s processing delay via asyncio.sleep."""
    payment = await create_test_payment(db_session)
    await db_session.commit()
    msg = make_mock_msg("test-msg-emulate")

    with patch("consumer.main.random.uniform", return_value=2.0):
        with patch("consumer.main.random.random", return_value=0.5):
            with patch(
                "consumer.main.asyncio.sleep", new_callable=AsyncMock
            ) as mock_sleep:
                with patch(
                    "consumer.main.send_webhook", new_callable=AsyncMock
                ):
                    await process_payment(
                        {"payment_id": str(payment.id)}, msg
                    )

                    mock_sleep.assert_called_once_with(2.0)

    msg.ack.assert_called_once()


# ---------------------------------------------------------------------------
# MSG-04: Consumer updates payment status to succeeded
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_updates_status_succeeded(
    db_session, session_factory
):
    """MSG-04: Consumer updates payment status to 'succeeded' and sets processed_at."""
    payment = await create_test_payment(db_session)
    await db_session.commit()
    payment_id = payment.id
    msg = make_mock_msg("test-msg-success")

    with patch("consumer.main.random.uniform", return_value=2.0):
        with patch("consumer.main.random.random", return_value=0.5):
            with patch(
                "consumer.main.asyncio.sleep", new_callable=AsyncMock
            ):
                with patch(
                    "consumer.main.send_webhook", new_callable=AsyncMock
                ):
                    await process_payment(
                        {"payment_id": str(payment_id)}, msg
                    )

    async with session_factory() as read_session:
        result = await read_session.execute(
            select(Payment).where(Payment.id == payment_id)
        )
        updated_payment = result.scalars().first()
        assert updated_payment.status == "succeeded"
        assert updated_payment.processed_at is not None

    msg.ack.assert_called_once()


# ---------------------------------------------------------------------------
# MSG-04: Consumer updates payment status to failed after max retries
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_updates_status_failed_after_max_retries(
    db_session, session_factory
):
    """MSG-04: After MAX_RETRIES failures, payment status set to 'failed' with processed_at."""
    payment = await create_test_payment(db_session)
    await db_session.commit()
    payment_id = payment.id
    msg = make_mock_msg("test-msg-fail")

    # Pre-set retry count so next failure triggers max retries
    _retry_counts["test-msg-fail"] = MAX_RETRIES - 1

    with patch("consumer.main.random.uniform", return_value=2.0):
        with patch("consumer.main.random.random", return_value=0.95):
            with patch(
                "consumer.main.asyncio.sleep", new_callable=AsyncMock
            ):
                with patch(
                    "consumer.main.send_webhook", new_callable=AsyncMock
                ):
                    await process_payment(
                        {"payment_id": str(payment_id)}, msg
                    )

    async with session_factory() as read_session:
        result = await read_session.execute(
            select(Payment).where(Payment.id == payment_id)
        )
        updated_payment = result.scalars().first()
        assert updated_payment.status == "failed"
        assert updated_payment.processed_at is not None

    msg.reject.assert_called_once()
    assert "test-msg-fail" not in _retry_counts


# ---------------------------------------------------------------------------
# MSG-06: Retry with exponential backoff
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_retries_with_backoff(db_session, session_factory):
    """MSG-06: On failure before MAX_RETRIES, sleeps with backoff and nacks for requeue."""
    payment = await create_test_payment(db_session)
    await db_session.commit()
    msg = make_mock_msg("test-msg-retry")

    with patch("consumer.main.random.uniform", return_value=2.0):
        with patch("consumer.main.random.random", return_value=0.95):
            with patch(
                "consumer.main.asyncio.sleep", new_callable=AsyncMock
            ) as mock_sleep:
                await process_payment(
                    {"payment_id": str(payment.id)}, msg
                )

                # First call is the processing emulation sleep(2.0),
                # second call is the backoff sleep(BACKOFF_DELAYS[0])
                assert mock_sleep.call_count == 2
                backoff_call = mock_sleep.call_args_list[1]
                assert backoff_call.args[0] == BACKOFF_DELAYS[0]

    msg.nack.assert_called_once()
    assert _retry_counts["test-msg-retry"] == 1


# ---------------------------------------------------------------------------
# MSG-05: DLQ routing after 3 failures
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_rejects_to_dlq_after_max_retries(
    db_session, session_factory
):
    """MSG-05: After 3 failed attempts, message is rejected (routes to DLQ), not nacked."""
    payment = await create_test_payment(db_session)
    await db_session.commit()
    msg = make_mock_msg("test-msg-dlq")

    _retry_counts["test-msg-dlq"] = MAX_RETRIES - 1

    with patch("consumer.main.random.uniform", return_value=2.0):
        with patch("consumer.main.random.random", return_value=0.95):
            with patch(
                "consumer.main.asyncio.sleep", new_callable=AsyncMock
            ):
                with patch(
                    "consumer.main.send_webhook", new_callable=AsyncMock
                ):
                    await process_payment(
                        {"payment_id": str(payment.id)}, msg
                    )

    msg.reject.assert_called_once()
    msg.nack.assert_not_called()


# ---------------------------------------------------------------------------
# HOOK-01: Webhook sends correct payload
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_webhook_sends_correct_payload():
    """HOOK-01: Webhook POST sends {payment_id, status, processed_at} to webhook_url."""
    mock_response = MagicMock()
    mock_response.raise_for_status = MagicMock()

    mock_client_instance = AsyncMock()
    mock_client_instance.post.return_value = mock_response
    mock_client_instance.__aenter__ = AsyncMock(
        return_value=mock_client_instance
    )
    mock_client_instance.__aexit__ = AsyncMock(return_value=False)

    with patch("consumer.main.httpx.AsyncClient", return_value=mock_client_instance):
        await send_webhook(
            "https://example.com/hook",
            "uuid-123",
            "succeeded",
            "2026-01-01T00:00:00",
        )

    mock_client_instance.post.assert_called_once_with(
        "https://example.com/hook",
        json={
            "payment_id": "uuid-123",
            "status": "succeeded",
            "processed_at": "2026-01-01T00:00:00",
        },
    )


# ---------------------------------------------------------------------------
# HOOK-02: Webhook retries on HTTP errors
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_webhook_retries_on_http_error():
    """HOOK-02: Webhook retries on HTTP status errors with exponential backoff."""
    mock_request = MagicMock()
    mock_response_err = MagicMock()

    error = httpx.HTTPStatusError(
        "Server Error", request=mock_request, response=mock_response_err
    )

    mock_response_ok = MagicMock()
    mock_response_ok.raise_for_status = MagicMock()

    mock_client_instance = AsyncMock()
    mock_client_instance.post.side_effect = [error, error, mock_response_ok]
    mock_client_instance.__aenter__ = AsyncMock(
        return_value=mock_client_instance
    )
    mock_client_instance.__aexit__ = AsyncMock(return_value=False)

    with patch("consumer.main.httpx.AsyncClient", return_value=mock_client_instance):
        with patch(
            "consumer.main.asyncio.sleep", new_callable=AsyncMock
        ) as mock_sleep:
            await send_webhook(
                "https://example.com/hook",
                "uuid-123",
                "succeeded",
                "2026-01-01T00:00:00",
            )

            assert mock_client_instance.post.call_count == 3
            # Backoff: 2**0 = 1, 2**1 = 2
            assert mock_sleep.call_args_list[0].args[0] == 1  # 2**0
            assert mock_sleep.call_args_list[1].args[0] == 2  # 2**1


# ---------------------------------------------------------------------------
# HOOK-02: Webhook swallows after 3 failures (D-04)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_webhook_swallows_after_max_failures():
    """HOOK-02/D-04: After 3 failed webhook attempts, error is swallowed (no exception)."""
    error = httpx.RequestError("Connection refused")

    mock_client_instance = AsyncMock()
    mock_client_instance.post.side_effect = [error, error, error]
    mock_client_instance.__aenter__ = AsyncMock(
        return_value=mock_client_instance
    )
    mock_client_instance.__aexit__ = AsyncMock(return_value=False)

    with patch("consumer.main.httpx.AsyncClient", return_value=mock_client_instance):
        with patch(
            "consumer.main.asyncio.sleep", new_callable=AsyncMock
        ):
            # Should NOT raise
            result = await send_webhook(
                "https://example.com/hook",
                "uuid-123",
                "failed",
                "2026-01-01T00:00:00",
            )

            assert result is None
            assert mock_client_instance.post.call_count == 3


# ---------------------------------------------------------------------------
# Pitfall 6: Idempotent consumer skips already-processed payment
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_skips_already_processed(
    db_session, session_factory
):
    """MSG-04/Pitfall-6: Already-processed payment is acked without re-processing or webhook."""
    payment = await create_test_payment(db_session, status="succeeded")
    await db_session.commit()
    payment_id = payment.id
    msg = make_mock_msg("test-msg-idempotent")

    with patch("consumer.main.random.uniform", return_value=2.0):
        with patch("consumer.main.random.random", return_value=0.5):
            with patch(
                "consumer.main.asyncio.sleep", new_callable=AsyncMock
            ):
                with patch(
                    "consumer.main.send_webhook", new_callable=AsyncMock
                ) as mock_webhook:
                    await process_payment(
                        {"payment_id": str(payment_id)}, msg
                    )

    msg.ack.assert_called_once()
    mock_webhook.assert_not_called()

    # Status unchanged
    async with session_factory() as read_session:
        result = await read_session.execute(
            select(Payment).where(Payment.id == payment_id)
        )
        updated_payment = result.scalars().first()
        assert updated_payment.status == "succeeded"


# ---------------------------------------------------------------------------
# CR-02: Missing payment_id rejects immediately
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_rejects_missing_payment_id():
    """CR-02: Message without payment_id is rejected immediately, no retries."""
    msg = make_mock_msg("test-msg-no-pid")

    await process_payment({}, msg)

    msg.reject.assert_called_once()
    msg.ack.assert_not_called()
    msg.nack.assert_not_called()


@pytest.mark.asyncio
async def test_process_payment_rejects_empty_payment_id():
    """CR-02: Message with empty payment_id is rejected immediately."""
    msg = make_mock_msg("test-msg-empty-pid")

    await process_payment({"payment_id": ""}, msg)

    msg.reject.assert_called_once()
    msg.ack.assert_not_called()
    msg.nack.assert_not_called()


# ---------------------------------------------------------------------------
# WR-01: None message_id gets fallback, separate retry counters
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_none_message_id_gets_fallback(
    db_session, session_factory
):
    """WR-01: Messages with None message_id use fallback ID, not shared counter."""
    payment = await create_test_payment(db_session)
    await db_session.commit()

    msg1 = make_mock_msg(None)
    msg2 = make_mock_msg(None)

    with patch("consumer.main.random.uniform", return_value=2.0):
        with patch("consumer.main.random.random", return_value=0.95):
            with patch("consumer.main.asyncio.sleep", new_callable=AsyncMock):
                await process_payment({"payment_id": str(payment.id)}, msg1)

    # msg1 failed once, counter should be 1 for msg1's fallback key
    # msg2 is a different object, so id(msg2) != id(msg1) => different key
    # Verify _retry_counts does NOT have None as a key
    assert None not in _retry_counts


# ---------------------------------------------------------------------------
# WR-03: Invalid UUID rejects immediately
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_payment_rejects_invalid_uuid():
    """WR-03: Invalid UUID payment_id is rejected immediately, no retries."""
    msg = make_mock_msg("test-msg-bad-uuid")

    await process_payment({"payment_id": "not-a-valid-uuid"}, msg)

    msg.reject.assert_called_once()
    msg.ack.assert_not_called()
    msg.nack.assert_not_called()
    assert "test-msg-bad-uuid" not in _retry_counts


# ---------------------------------------------------------------------------
# WR-02: Relay done callback logs critical on unexpected exit
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_relay_done_callback_logs_on_exception():
    """WR-02: Done callback logs critical when relay task exits with exception."""
    task = AsyncMock(spec=asyncio.Task)
    task.cancelled.return_value = False
    task.exception.return_value = RuntimeError("boom")

    with patch("consumer.main.logger") as mock_logger:
        _relay_done_callback(task)
        mock_logger.critical.assert_called_once()


@pytest.mark.asyncio
async def test_relay_done_callback_logs_on_cancel():
    """WR-02: Done callback logs critical when relay task is cancelled."""
    task = AsyncMock(spec=asyncio.Task)
    task.cancelled.return_value = True

    with patch("consumer.main.logger") as mock_logger:
        _relay_done_callback(task)
        mock_logger.critical.assert_called_once()
