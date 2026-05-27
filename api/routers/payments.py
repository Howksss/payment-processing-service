import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import verify_api_key
from app.db import get_db
from app.models import OutboxEvent, Payment
from app.schemas import PaymentCreate, PaymentResponse

router = APIRouter(tags=["payments"])


@router.post(
    "/payments",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentResponse,
    dependencies=[Depends(verify_api_key)],
)
async def create_payment(
    body: PaymentCreate,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    db: AsyncSession = Depends(get_db),
) -> PaymentResponse:
    """
    POST /api/v1/payments -- creates a payment.

    Idempotency: duplicate Idempotency-Key returns the existing payment (D-09).
    Atomicity: payment row + outbox row written in single transaction (MSG-01).
    """
    # INSERT ON CONFLICT DO NOTHING RETURNING * -- atomic idempotency guard (D-09)
    stmt = (
        insert(Payment)
        .values(
            amount=body.amount,
            currency=body.currency.value,
            description=body.description,
            payment_metadata=body.metadata,
            idempotency_key=idempotency_key,
            webhook_url=str(body.webhook_url) if body.webhook_url else None,
            status="pending",
        )
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
        .returning(Payment)
    )

    async with db.begin():
        result = await db.execute(stmt)
        payment = result.scalars().first()

        if payment is None:
            # Conflict -- idempotency_key already exists; return existing payment
            existing = await db.execute(
                select(Payment).where(Payment.idempotency_key == idempotency_key)
            )
            payment = existing.scalars().one()
            # No outbox row written -- duplicate request, not a new event
        else:
            # New payment -- write outbox row in SAME transaction (MSG-01 atomicity)
            outbox = OutboxEvent(
                payment_id=payment.id,
                payload={
                    "payment_id": str(payment.id),
                    "amount": str(payment.amount),
                    "currency": payment.currency,
                },
                status="pending",
            )
            db.add(outbox)

    return PaymentResponse.model_validate(payment)


@router.get(
    "/payments/{payment_id}",
    response_model=PaymentResponse,
    dependencies=[Depends(verify_api_key)],
)
async def get_payment(
    payment_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
) -> PaymentResponse:
    """GET /api/v1/payments/{payment_id} -- retrieve payment detail (API-02)."""
    result = await db.execute(
        select(Payment).where(Payment.id == payment_id)
    )
    payment = result.scalars().first()
    if payment is None:
        raise HTTPException(
            status_code=404,
            detail=f"Payment {payment_id} not found",
        )
    return PaymentResponse.model_validate(payment)
