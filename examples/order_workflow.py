"""Example: an e-commerce order pipeline.

            +--> charge_card --+
  validate -+                  +--> ship --> notify
            +--> reserve_stock-+

Run it:
    python -m minitemporal register examples.order_workflow:WORKFLOW
    python -m minitemporal worker --activities examples.order_workflow:registry
    curl -X POST localhost:8000/v1/runs -H 'content-type: application/json' \
         -d '{"workflow": "order", "input": {"order_id": 42, "amount": 999}}'
"""

import asyncio
import random

from minitemporal import ActivityRegistry, NonRetryableError, Workflow

registry = ActivityRegistry()

WORKFLOW = Workflow("order")
validate = WORKFLOW.step("validate", "validate_order")
charge = WORKFLOW.step(
    "charge", "charge_card", after=[validate],
    retry={"max_attempts": 5, "initial_interval": 0.5, "non_retryable_errors": ["CardDeclined"]},
)
reserve = WORKFLOW.step("reserve", "reserve_stock", after=[validate])
ship = WORKFLOW.step("ship", "ship_order", after=[charge, reserve], timeout_seconds=10)
WORKFLOW.step("notify", "send_email", after=[ship])


class CardDeclined(Exception):
    pass


@registry.activity("validate_order")
async def validate_order(ctx, payload):
    order = payload["input"]
    if order.get("amount", 0) <= 0:
        raise NonRetryableError("amount must be positive")
    return {"order_id": order["order_id"], "amount": order["amount"]}


@registry.activity("charge_card")
async def charge_card(ctx, payload):
    await asyncio.sleep(0.1)
    if random.random() < 0.3:  # flaky payment gateway
        raise ConnectionError("payment gateway timeout")
    # Pass ctx.idempotency_key to the payment provider so a retry never double-charges.
    return {"charge_id": f"ch_{ctx.run_id.hex[:12]}", "amount": payload["deps"]["validate"]["amount"]}


@registry.activity("reserve_stock")
async def reserve_stock(ctx, payload):
    await asyncio.sleep(0.05)
    return {"reserved": True}


@registry.activity("ship_order")
async def ship_order(ctx, payload):
    await asyncio.sleep(0.1)
    return {"tracking": f"TRK-{payload['deps']['charge']['charge_id'][-6:]}"}


@registry.activity("send_email")
async def send_email(ctx, payload):
    return {"sent": True, "tracking": payload["deps"]["ship"]["tracking"]}
