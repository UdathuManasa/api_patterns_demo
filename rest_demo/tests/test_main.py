
import pytest
import httpx

BASE = "http://localhost:8081"

GOOD_ORDER = {
    "customerId": "cust_7",
    "items": [
        {"itemId": "masala-dosa", "qty": 2},
        {"itemId": "gulab-jamun", "qty": 1}
    ]
}


# ---------------- HTTP test client ----------------

@pytest.fixture(scope="module")
def client():
    with httpx.Client(base_url=BASE, timeout=5.0) as c:
        try:
            c.get("/menu")
        except httpx.ConnectError:
            pytest.fail(
                f"Cannot reach {BASE} -- start the server first"
            )

        yield c


def call(client, method, path, body=None, headers=None):
    request_headers = dict(headers or {})

    if body is not None:
        request_headers["Content-Type"] = "application/json"

    return client.request(
        method,
        path,
        content=body,
        headers=request_headers
    )


def create_order(client, body=None, headers=None):
    import json

    if body is None:
        body = json.dumps(GOOD_ORDER)

    return call(client, "POST", "/orders", body, headers)


# ---------------- TODO(1): Create order ----------------

def test_create_order(client):
    response = create_order(client)

    assert response.status_code == 201

    data = response.json()

    order_id = data["id"]

    assert order_id.startswith("ord_")
    assert data["status"] == "PLACED"
    assert data["total"] == 337

    assert response.headers.get("Location") == f"/orders/{order_id}"


def test_create_order_validation(client):
    # Missing customerId
    response = create_order(
        client,
        '{"items":[{"itemId":"masala-dosa","qty":1}]}'
    )
    assert response.status_code == 400

    # Empty items
    response = create_order(
        client,
        '{"customerId":"c1","items":[]}'
    )
    assert response.status_code == 400

    # Unknown itemId
    response = create_order(
        client,
        '{"customerId":"c1","items":[{"itemId":"pizza","qty":1}]}'
    )
    assert response.status_code == 400

    # Quantity zero
    response = create_order(
        client,
        '{"customerId":"c1","items":[{"itemId":"masala-dosa","qty":0}]}'
    )
    assert response.status_code == 400

    # Malformed JSON
    response = create_order(client, "{oops")
    assert response.status_code == 400


# ---------------- TODO(2): Get order ----------------

def test_get_order(client):
    created = create_order(client).json()
    order_id = created["id"]

    response = call(client, "GET", f"/orders/{order_id}")

    assert response.status_code == 200
    assert response.json()["id"] == order_id


def test_get_missing_order(client):
    response = call(client, "GET", "/orders/ord_999999")

    assert response.status_code == 404


# ---------------- TODO(3): List, filter, paginate ----------------

def test_list_and_paginate(client):

    # Create four orders
    for _ in range(4):
        create_order(client)

    response = call(client, "GET", "/orders?limit=2")

    assert response.status_code == 200

    data = response.json()

    assert len(data["items"]) == 2
    assert data["total"] >= 4
    assert data["limit"] == 2

    # Check offset
    response_a = call(
        client, "GET", "/orders?limit=1&offset=0"
    )

    response_b = call(
        client, "GET", "/orders?limit=1&offset=1"
    )

    id_a = response_a.json()["items"][0]["id"]
    id_b = response_b.json()["items"][0]["id"]

    assert id_a != id_b


def test_list_validation(client):

    # Invalid status
    response = call(client, "GET", "/orders?status=BOGUS")
    assert response.status_code == 400

    # Invalid limit
    response = call(client, "GET", "/orders?limit=abc")
    assert response.status_code == 400

    # Limit exceeds maximum
    response = call(client, "GET", "/orders?limit=500")
    assert response.status_code == 400


# ---------------- TODO(4): Cancel with PATCH ----------------

def test_cancel_order(client):

    created = create_order(client).json()
    order_id = created["id"]

    # Cancel a PLACED order
    response = call(
        client,
        "PATCH",
        f"/orders/{order_id}",
        '{"status":"CANCELLED"}'
    )

    assert response.status_code == 200
    assert response.json()["status"] == "CANCELLED"

    # Verify cancelled filter
    response = call(
        client,
        "GET",
        "/orders?status=CANCELLED&limit=50"
    )

    assert response.status_code == 200

    data = response.json()

    assert all(
        order["status"] == "CANCELLED"
        for order in data["items"]
    )

    assert any(
        order["id"] == order_id
        for order in data["items"]
    )


def test_customer_cannot_deliver_order(client):

    order_id = create_order(client).json()["id"]

    response = call(
        client,
        "PATCH",
        f"/orders/{order_id}",
        '{"status":"DELIVERED"}'
    )

    assert response.status_code == 400


def test_cannot_cancel_preparing_order(client):

    order_id = create_order(client).json()["id"]

    # Admin advances the order
    call(
        client,
        "POST",
        f"/admin/orders/{order_id}/advance",
        ""
    )

    response = call(
        client,
        "PATCH",
        f"/orders/{order_id}",
        '{"status":"CANCELLED"}'
    )

    assert response.status_code == 409


def test_patch_missing_order(client):

    response = call(
        client,
        "PATCH",
        "/orders/ord_999999",
        '{"status":"CANCELLED"}'
    )

    assert response.status_code == 404


def test_delete_not_allowed(client):

    order_id = create_order(client).json()["id"]

    response = call(
        client,
        "DELETE",
        f"/orders/{order_id}"
    )

    assert response.status_code == 405
    assert "Allow" in response.headers


# ---------------- TODO(5): Idempotency ----------------

def test_idempotency_same_key(client):

    import time

    key = f"key-{time.time_ns()}"

    first = create_order(
        client,
        headers={"Idempotency-Key": key}
    )

    second = create_order(
        client,
        headers={"Idempotency-Key": key}
    )

    assert first.status_code == 201
    assert second.status_code == 200

    assert first.json()["id"] == second.json()["id"]

    assert second.headers.get("Idempotent-Replayed") == "true"


def test_idempotency_different_keys(client):

    import time

    key_a = f"a-{time.time_ns()}"
    key_b = f"b-{time.time_ns()}"

    first = create_order(
        client,
        headers={"Idempotency-Key": key_a}
    )

    second = create_order(
        client,
        headers={"Idempotency-Key": key_b}
    )

    assert first.json()["id"] != second.json()["id"]
test_create_order_validation(client)