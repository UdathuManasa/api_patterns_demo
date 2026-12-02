
import time
import random
import threading
from itertools import count
from dataclasses import dataclass, field
from typing import Optional

from fastapi import FastAPI, HTTPException, Request, Response
import uvicorn


PORT = 8082

LIFECYCLE = [
    "PLACED",
    "ACCEPTED",
    "PREPARING",
    "OUT_FOR_DELIVERY",
    "DELIVERED"
]

MAX_WAIT_MS = 30_000

app = FastAPI(title="Tracking Server")


# --------------------------------------------------
# Tracked order
# --------------------------------------------------

@dataclass
class TrackedOrder:
    id: str
    condition: threading.Condition = field(
        default_factory=threading.Condition
    )
    step: int = 0
    version: int = 1
    changed_at: int = field(
        default_factory=lambda: int(time.time() * 1000)
    )

    def is_done(self):
        return self.step == len(LIFECYCLE) - 1

    # Called by the kitchen simulation
    def advance(self):
        with self.condition:
            if self.is_done():
                return

            self.step += 1
            self.version += 1
            self.changed_at = int(time.time() * 1000)

            # Wake up all long-polling requests
            self.condition.notify_all()

            current_status = LIFECYCLE[self.step]
            current_version = self.version

        print(
            f"   [kitchen] {self.id} -> "
            f"{current_status} (v{current_version})"
        )

    # Must be called while holding the condition lock
    def snapshot(self):
        return {
            "orderId": self.id,
            "status": LIFECYCLE[self.step],
            "version": self.version,
            "changedAt": self.changed_at
        }


# --------------------------------------------------
# Shared application state
# --------------------------------------------------

ORDERS = {}
ORDERS_LOCK = threading.Lock()
SEQ = count(101)


# --------------------------------------------------
# Kitchen simulation
# --------------------------------------------------

def schedule_next_step(order, step_ms):

    delay = (
        step_ms *
        random.uniform(0.5, 1.5) /
        1000
    )

    def kitchen_worker():
        time.sleep(delay)

        order.advance()

        if not order.is_done():
            schedule_next_step(order, step_ms)

    thread = threading.Thread(
        target=kitchen_worker,
        daemon=True
    )

    thread.start()


# --------------------------------------------------
# POST /orders
# --------------------------------------------------

@app.post("/orders", status_code=201)
async def create_order(request: Request):

    try:
        body = await request.json()
    except Exception:
        raise HTTPException(
            status_code=400,
            detail="Malformed JSON"
        )

    if not isinstance(body, dict):
        raise HTTPException(
            status_code=400,
            detail="Body must be a JSON object"
        )

    step_ms = 3000

    if "stepMs" in body:
        try:
            step_ms = int(body["stepMs"])
        except (ValueError, TypeError):
            raise HTTPException(
                status_code=400,
                detail="stepMs must be a number"
            )

    if step_ms <= 0:
        raise HTTPException(
            status_code=400,
            detail="stepMs must be positive"
        )

    with ORDERS_LOCK:
        order_id = f"ord_{next(SEQ)}"

        order = TrackedOrder(id=order_id)

        ORDERS[order_id] = order

    schedule_next_step(order, step_ms)

    with order.condition:
        return order.snapshot()


# --------------------------------------------------
# GET /orders/{id}/status
# --------------------------------------------------

@app.get("/orders/{order_id}/status")
def get_order_status(
    order_id: str,
    sinceVersion: Optional[str] = None,
    timeoutMs: Optional[str] = None
):

    # 1. Find the order
    with ORDERS_LOCK:
        order = ORDERS.get(order_id)

    if order is None:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown order {order_id}"
        )

    # 2. No sinceVersion means SHORT polling
    if sinceVersion is None:
        with order.condition:
            return order.snapshot()

    # 3. Validate long-poll parameters
    try:
        since_version = int(sinceVersion)
        timeout_ms = (
            int(timeoutMs) if timeoutMs is not None else 25000
        )
    except (ValueError, TypeError):
        raise HTTPException(
            status_code=400,
            detail="sinceVersion and timeoutMs must be integers"
        )

    if since_version < 0 or timeout_ms < 0:
        raise HTTPException(
            status_code=400,
            detail="sinceVersion and timeoutMs must be non-negative"
        )

    # Cap maximum wait time
    timeout_ms = min(timeout_ms, MAX_WAIT_MS)

    # 4. LONG POLLING
    deadline = time.monotonic() + timeout_ms / 1000

    snapshot = None

    with order.condition:

        # Wait until version changes or timeout expires
        while order.version <= since_version:

            remaining = deadline - time.monotonic()

            if remaining <= 0:
                break

            order.condition.wait(timeout=remaining)

        # 5. Check whether a new version arrived
        if order.version > since_version:
            snapshot = order.snapshot()

    # 6. Send response AFTER releasing the lock
    if snapshot is not None:
        return snapshot

    # Timeout: no new status
    return Response(status_code=204)


# --------------------------------------------------
# Run server
# --------------------------------------------------

if __name__ == "__main__":
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=PORT
    )
