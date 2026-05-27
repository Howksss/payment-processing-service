import asyncio
import logging
import random
from datetime import datetime, timezone
from uuid import UUID

import httpx
from faststream import FastStream, AckPolicy
from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue, ExchangeType
from faststream.rabbit.annotations import RabbitMessage
from sqlalchemy import select

from app.db import AsyncSessionLocal
from app.models import Payment, OutboxEvent
from app.settings import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

# --- Broker & App ---
broker = RabbitBroker(settings.RABBITMQ_URL)
app = FastStream(broker)

# --- RabbitMQ Topology ---
payments_exchange = RabbitExchange(
    "payments.exchange", type=ExchangeType.DIRECT, durable=True
)
dlx_exchange = RabbitExchange(
    "payments.dlx", type=ExchangeType.DIRECT, durable=True
)

payments_queue = RabbitQueue(
    "payments.queue",
    durable=True,
    routing_key="payment.process",
    arguments={
        "x-dead-letter-exchange": "payments.dlx",
        "x-dead-letter-routing-key": "payment.dead",
    },
)
dlq_queue = RabbitQueue("payments.dlq", durable=True, routing_key="payment.dead")

# --- Retry tracking (in-memory, single consumer -- D-10) ---
_retry_counts: dict[str, int] = {}
MAX_RETRIES = 3
BACKOFF_DELAYS = [1, 2, 4]


# --- Outbox Relay (D-06, D-07, D-08, D-09, MSG-02) ---
async def outbox_relay_loop() -> None:
    """Poll outbox table, publish pending events to RabbitMQ, mark published."""
    while True:
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    result = await session.execute(
                        select(OutboxEvent)
                        .where(OutboxEvent.status == "pending")
                        .with_for_update(skip_locked=True)
                        .limit(10)
                    )
                    events = result.scalars().all()
                    for event in events:
                        await broker.publish(
                            event.payload,
                            exchange=payments_exchange,
                            routing_key="payment.process",
                        )
                        # D-07: mark published immediately per row
                        event.status = "published"
                        event.processed_at = datetime.now(timezone.utc)
        except Exception:
            logger.exception("Outbox relay error")
        await asyncio.sleep(1)  # D-09: 1s polling interval


_relay_task: asyncio.Task | None = None


def _relay_done_callback(t: asyncio.Task) -> None:
    if t.cancelled():
        logger.critical("Outbox relay task was cancelled")
    elif t.exception():
        logger.critical("Outbox relay task exited with exception: %s", t.exception())


@app.after_startup
async def start_relay() -> None:
    global _relay_task
    _relay_task = asyncio.create_task(outbox_relay_loop())
    _relay_task.add_done_callback(_relay_done_callback)


# --- DLQ subscriber (ensures queue+exchange binding exists -- Pitfall 5) ---
@broker.subscriber(dlq_queue, dlx_exchange)
async def dlq_handler(body: dict, msg: RabbitMessage) -> None:
    logger.warning("Message in DLQ: payment_id=%s", body.get("payment_id"))
    await msg.ack()


# --- Webhook sender (D-01, D-02, D-04, HOOK-01, HOOK-02) ---
async def send_webhook(
    webhook_url: str, payment_id: str, status: str, processed_at: str
) -> None:
    payload = {
        "payment_id": payment_id,
        "status": status,
        "processed_at": processed_at,
    }
    async with httpx.AsyncClient(timeout=settings.WEBHOOK_TIMEOUT) as client:
        for attempt in range(3):
            try:
                resp = await client.post(webhook_url, json=payload)
                resp.raise_for_status()
                return
            except (httpx.HTTPStatusError, httpx.RequestError) as e:
                logger.warning("Webhook attempt %d failed: %s", attempt + 1, e)
                if attempt < 2:
                    await asyncio.sleep(2 ** attempt)  # 1s, 2s
    logger.error(
        "Webhook delivery failed after 3 attempts for payment %s", payment_id
    )


# --- Main subscriber (MSG-03, MSG-04, MSG-05, MSG-06, D-03, D-10) ---
@broker.subscriber(
    payments_queue, payments_exchange, ack_policy=AckPolicy.MANUAL
)
async def process_payment(body: dict, msg: RabbitMessage) -> None:
    payment_id = body.get("payment_id")
    if not payment_id:
        logger.error("Message missing payment_id, rejecting: %s", body)
        await msg.reject()
        return

    message_id = msg.message_id or f"fallback-{payment_id}-{id(msg)}"

    try:
        uuid_payment_id = UUID(payment_id)
    except ValueError:
        logger.error("Invalid UUID in payment_id: %s, rejecting", payment_id)
        await msg.reject()
        return

    attempt = _retry_counts.get(message_id, 0)

    try:
        # Emulate processing (MSG-03: 2-5s, 90/10 success/fail)
        await asyncio.sleep(random.uniform(2, 5))
        success = random.random() < 0.9

        if not success:
            raise Exception("Payment processing failed (emulated)")

        # Update DB on success (MSG-04)
        webhook_url = None
        async with AsyncSessionLocal() as session:
            async with session.begin():
                result = await session.execute(
                    select(Payment).where(Payment.id == uuid_payment_id)
                )
                payment = result.scalars().first()
                if payment and payment.status == "pending":
                    payment.status = "succeeded"
                    payment.processed_at = datetime.now(timezone.utc)
                    webhook_url = payment.webhook_url

        # Webhook (HOOK-01, D-03: inline after DB update)
        if webhook_url:
            await send_webhook(
                webhook_url,
                payment_id,
                "succeeded",
                datetime.now(timezone.utc).isoformat(),
            )

        _retry_counts.pop(message_id, None)
        await msg.ack()

    except Exception:
        attempt += 1
        _retry_counts[message_id] = attempt
        logger.warning(
            "Payment %s processing attempt %d failed", payment_id, attempt
        )

        if attempt >= MAX_RETRIES:
            # Mark as failed in DB before DLQ
            webhook_url = None
            try:
                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        result = await session.execute(
                            select(Payment).where(Payment.id == uuid_payment_id)
                        )
                        payment = result.scalars().first()
                        if payment and payment.status == "pending":
                            payment.status = "failed"
                            payment.processed_at = datetime.now(timezone.utc)
                            webhook_url = payment.webhook_url

                # Webhook for failed status (D-03, HOOK-01)
                if webhook_url:
                    await send_webhook(
                        webhook_url,
                        payment_id,
                        "failed",
                        datetime.now(timezone.utc).isoformat(),
                    )
            except Exception:
                logger.exception(
                    "Failed to update DB/send webhook for payment %s", payment_id
                )
            finally:
                _retry_counts.pop(message_id, None)
                await msg.reject()  # Routes to DLQ via x-dead-letter-exchange
        else:
            await asyncio.sleep(BACKOFF_DELAYS[attempt - 1])  # 1s, 2s, 4s
            await msg.nack()  # Requeue for retry (requeue=True is default)
