
from enum import Enum
from itertools import count
from datetime import datetime, timezone
from threading import Lock
from typing import Optional
import uuid
from fastapi.responses import JSONResponse

from fastapi import FastAPI, HTTPException, Header, Query, Response,status
from pydantic import BaseModel

#uvicorn order:app --reload --port 8081
app = FastAPI(title="QuickBite Order API")

PORT = 8081


# ---------- Domain ----------

class Status(str, Enum):
    PLACED = "PLACED"
    PREPARING = "PREPARING"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class MenuItem(BaseModel):
    itemId: str
    name: str
    price: int


class Item(BaseModel):
    itemId: str
    qty: int


class OrderRequest(BaseModel):
    customerId: str
    items: list[Item]


class PatchOrderRequest(BaseModel):
    status: Optional[str] = None


class Order(BaseModel):
    id: str
    customerId: str
    items: list[Item]
    total: int
    status: Status
    createdAt: str


# ---------- Menu ----------

MENU = {
    "paneer-tikka": MenuItem(
        itemId="paneer-tikka",
        name="Paneer Tikka",
        price=249
    ),
    "masala-dosa": MenuItem(
        itemId="masala-dosa",
        name="Masala Dosa",
        price=129
    ),
    "veg-biryani": MenuItem(
        itemId="veg-biryani",
        name="Veg Biryani",
        price=219
    ),
    "gulab-jamun": MenuItem(
        itemId="gulab-jamun",
        name="Gulab Jamun",
        price=79
    )
}


# ---------- In-memory storage ----------

ORDERS: dict[str, Order] = {}

# Idempotency key -> order ID
IDEMPOTENCY_KEYS: dict[str, str] = {}

SEQ = count(1001)

# Protect shared state when requests execute concurrently
ORDERS_LOCK = Lock()


# ---------- Menu endpoint (given) ----------

@app.get("/menu")
def menu():
    return list(MENU.values())


# ---------- TODO(1): Create order ----------
# POST /orders
#
# Requirements:
# - customerId must be non-blank
# - items must be non-empty
# - itemId must exist in MENU
# - qty must be between 1 and 20
# - calculate total
# - generate order ID
# - status = PLACED
# - return 201 and Location header
#
# TODO(5): Implement Idempotency-Key support.


@app.post("/orders")
def create_order(
    request: OrderRequest,
    response: Response,
    idempotency_key: Optional[str] = Header(
        default=None,
        alias="Idempotency-Key"
    )
):
    customer_id = request.customerId
    items = request.items

    if not customer_id or not customer_id.strip():
        raise HTTPException(
            status_code=400,
            detail="customerId must be non-blank"
        )

    if not items:
        raise HTTPException(
            status_code=400,
            detail="Items must be non-empty"
        )

    total_cost = 0

    for item in items:
        item_id = item.itemId
        quantity = item.qty

        if not 1 <= quantity <= 20:
            raise HTTPException(
                status_code=400,
                detail="qty must be between 1 and 20"
            )

        if item_id not in MENU:
            raise HTTPException(
                status_code=400,
                detail=f"Unknown item: {item_id}"
            )

        total_cost += MENU[item_id].price * quantity

    with ORDERS_LOCK:
        if idempotency_key and idempotency_key in IDEMPOTENCY_KEYS:
            existing_order_id = IDEMPOTENCY_KEYS[idempotency_key]
            existing_order = ORDERS[existing_order_id]

            response.status_code = 200
            response.headers["Idempotent-Replayed"] = "true"

            return existing_order
        
        order_id = f"ord_{next(SEQ)}"

        order = Order(
            id=order_id,
            customerId=customer_id,
            items=items,
            total=total_cost,
            status=Status.PLACED,
            createdAt=datetime.now(timezone.utc).isoformat()
        )

        ORDERS[order_id] = order
        # 4. Remember the idempotency key
        if idempotency_key:
            IDEMPOTENCY_KEYS[idempotency_key] = order_id

    response.status_code = 201
    response.headers["Location"] = f"/orders/{order_id}"

    return order
# if idempotency_key in IDEMPOTENCY_KEYS:
#     return existing_order

# create_new_order()
# IDEMPOTENCY_KEYS[idempotency_key] = order_id


class Order(BaseModel):
    id: str
    customerId: str
    items: list[Item]
    total: int
    status: Status
    createdAt: str
# ---------- TODO(2): Get order ----------
# GET /orders/{id}
#
# Return 200 if found, otherwise 404.

@app.get("/orders/{order_id}")
def get_order(order_id: str):

    # YOUR IMPLEMENTATION HERE
    if order_id not in ORDERS:
        raise HTTPException(
            status_code=404,
            detail="Order not found"
        )
    return ORDERS[order_id]


# ---------- TODO(3): List, filter and paginate ----------
# GET /orders?status=PLACED&limit=10&offset=0
#
# Requirements:
# - status optional
# - invalid status -> 400
# - limit default 10, maximum 50
# - offset default 0
# - invalid numbers -> 400
# - total = count after filtering, before pagination

@app.get("/orders")
def list_orders(
    status: Optional[str] = None,
    limit: str = "10",
    offset: str = "0"
):
    # 1. Validate and convert pagination parameters
    try:
        limit_value = int(limit)
        offset_value = int(offset)
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="limit and offset must be integers"
        )

    if not 1 <= limit_value <= 50:
        raise HTTPException(
            status_code=400,
            detail="limit must be between 1 and 50"
        )

    if offset_value < 0:
        raise HTTPException(
            status_code=400,
            detail="offset must be non-negative"
        )

    # 2. Get all orders
    with ORDERS_LOCK:
        all_orders = list(ORDERS.values())

    # 3. Filter by status if provided
    if status is not None:
        try:
            requested_status = Status(status)
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid status: {status}"
            )

        filtered_orders = [
            order for order in all_orders
            if order.status == requested_status
        ]
    else:
        filtered_orders = all_orders

    # 4. Calculate total BEFORE pagination
    total = len(filtered_orders)

    # 5. Apply pagination
    paginated_orders = filtered_orders[
        offset_value : offset_value + limit_value
    ]

    # 6. Return response
    return {
        "items": paginated_orders,
        "total": total,
        "limit": limit_value,
        "offset": offset_value
    }


# ---------- TODO(4): Cancel order ----------
# PATCH /orders/{id}
#
# Requirements:
# - Missing order -> 404
# - Only CANCELLED is allowed -> otherwise 400
# - Only PLACED orders can be cancelled
# - Other states -> 409
# - Return updated order

@app.patch("/orders/{order_id}")
def patch_order(
    order_id: str,
    request: PatchOrderRequest
):

    # 1. Check whether order exists
    with ORDERS_LOCK:
        if order_id not in ORDERS:
            raise HTTPException(
                status_code=404,
                detail="Order not found"
            )

        order = ORDERS[order_id]

        # 2. Validate requested status
        if request.status is None:
            raise HTTPException(
                status_code=400,
                detail="status is required"
            )

        if request.status != "CANCELLED":
            raise HTTPException(
                status_code=400,
                detail="Only CANCELLED status is allowed"
            )

        # 3. Check current order status
        if order.status != Status.PLACED:
            raise HTTPException(
                status_code=409,
                detail=f"Cannot cancel an order that is {order.status.value}"
            )

        # 4. Update order status
        updated_order = order.model_copy(
            update={"status": Status.CANCELLED}
        )

        ORDERS[order_id] = updated_order

        return updated_order


# ---------- Admin endpoint (given) ----------
# POST /admin/orders/{id}/advance
#
# PLACED -> PREPARING
# PREPARING -> OUT_FOR_DELIVERY
# OUT_FOR_DELIVERY -> DELIVERED

@app.post("/admin/orders/{order_id}/advance")
def admin_advance(order_id: str):

    with ORDERS_LOCK:

        order = ORDERS.get(order_id)

        if order is None:
            raise HTTPException(
                status_code=404,
                detail="Order not found"
            )

        if order.status == Status.PLACED:
            next_status = Status.PREPARING

        elif order.status == Status.PREPARING:
            next_status = Status.OUT_FOR_DELIVERY

        elif order.status == Status.CANCELLED:
            next_status = Status.CANCELLED

        else:
            next_status = Status.DELIVERED

        updated = order.model_copy(
            update={"status": next_status}
        )

        ORDERS[order.id] = updated

        return updated
