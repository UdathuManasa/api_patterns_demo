from __future__ import annotations

import hashlib
import hmac
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

# Exercise 05 — QuickBite's backend, which RECEIVES webhooks from QuickPay.
#
# Run:  python merchant_app.py           (http://localhost:8092)
#       python merchant_app.py --flaky   (fails the first 2 webhooks with 503, to watch retries)
#
#   POST /orders {"amount":499}     -> creates an order, asks QuickPay to charge it -> 201 PENDING_PAYMENT
#   GET  /orders/{id}               -> watch it flip to PAID / PAYMENT_FAILED when the webhook lands
#   POST /webhooks/quickpay         -> the webhook receiver (TODO 3, 4, 5)
#   GET  /stats                     -> counters for received / duplicate / rejected webhooks

PORT = 8092
GATEWAY = "http://localhost:8091"
WEBHOOK_SECRET = "whsec_quickbite_demo_123"
TOLERANCE_SECONDS = 5 * 60

STATE_LOCK = threading.Lock()
ORDERS: dict[str, dict[str, Any]] = {}
PROCESSED_EVENTS: set[str] = set()
SEQ = 700
RECEIVED = 0
DUPLICATES = 0
REJECTED = 0
FLAKY_FAILURES_LEFT = 0


class BadRequestError(Exception):
    pass


class TodoNotImplementedError(NotImplementedError):
    pass


def next_seq() -> int:
    global SEQ
    with STATE_LOCK:
        SEQ += 1
        return SEQ


def inc_counter(name: str, delta: int = 1) -> int:
    global RECEIVED, DUPLICATES, REJECTED
    with STATE_LOCK:
        if name == "received":
            RECEIVED += delta
            return RECEIVED
        if name == "duplicates":
            DUPLICATES += delta
            return DUPLICATES
        if name == "rejected":
            REJECTED += delta
            return REJECTED
        raise ValueError(f"Unknown counter: {name}")


def get_counter(name: str) -> int:
    with STATE_LOCK:
        if name == "received":
            return RECEIVED
        if name == "duplicates":
            return DUPLICATES
        if name == "rejected":
            return REJECTED
        raise ValueError(f"Unknown counter: {name}")


def consume_flaky_failure() -> bool:
    global FLAKY_FAILURES_LEFT
    with STATE_LOCK:
        if FLAKY_FAILURES_LEFT > 0:
            FLAKY_FAILURES_LEFT -= 1
            return True
        return False


def hmac_hex(secret: str, message: str) -> str:
    return hmac.new(
        secret.encode("utf-8"),
        message.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def parse_json_object(raw: str) -> dict[str, Any]:
    if not raw or not raw.strip():
        raise BadRequestError("Request body is required")
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise BadRequestError(f"Malformed JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise BadRequestError("Body must be a JSON object")
    return parsed


def send_json(handler: BaseHTTPRequestHandler, status: int, body: Any) -> None:
    payload = b"" if body is None else json.dumps(body, separators=(",", ":")).encode("utf-8")
    handler.send_response(status)
    if payload:
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(payload)))
    else:
        handler.send_header("Content-Length", "0")
    handler.end_headers()
    print(f"{handler.command:<6} {handler.path:<40} -> {status}")
    if payload:
        handler.wfile.write(payload)


def method_not_allowed(handler: BaseHTTPRequestHandler, allow: str) -> None:
    handler.send_response(405)
    handler.send_header("Allow", allow)
    handler.send_header("Content-Type", "application/json")
    body = json.dumps(
        {"error": f"{handler.command} not allowed here. Allowed: {allow}"},
        separators=(",", ":"),
    ).encode("utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    print(f"{handler.command:<6} {handler.path:<40} -> 405")
    handler.wfile.write(body)


def query_params(handler: BaseHTTPRequestHandler) -> dict[str, str]:
    raw_query = urlparse(handler.path).query
    if not raw_query:
        return {}
    parsed = parse_qs(raw_query, keep_blank_values=True)
    return {k: v[0] for k, v in parsed.items()}


def create_order(handler: BaseHTTPRequestHandler, raw_body: str) -> None:
    """Given: create an order and start a payment. Note we do NOT wait for the payment result."""
    body = parse_json_object(raw_body)
    amount_val = body.get("amount")
    if isinstance(amount_val, bool) or not isinstance(amount_val, (int, float)) or amount_val <= 0:
        send_json(handler, 400, {"error": "amount must be a positive number"})
        return

    amount = int(amount_val)
    order_id = f"ord_{next_seq()}"
    order: dict[str, Any] = {
        "orderId": order_id,
        "amount": amount,
        "status": "PENDING_PAYMENT",
    }

    with STATE_LOCK:
        ORDERS[order_id] = order

    req_payload = json.dumps(
        {
            "orderId": order_id,
            "amount": amount,
            "webhookUrl": f"http://localhost:{PORT}/webhooks/quickpay",
        },
        separators=(",", ":"),
    ).encode("utf-8")

    try:
        req = urllib.request.Request(
            f"{GATEWAY}/payments",
            data=req_payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp_text = resp.read().decode("utf-8")
            parsed = json.loads(resp_text)
            if isinstance(parsed, dict) and isinstance(parsed.get("paymentId"), str):
                with STATE_LOCK:
                    order["paymentId"] = parsed["paymentId"]
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError):
        with STATE_LOCK:
            ORDERS.pop(order_id, None)
        send_json(
            handler,
            502,
            {"error": "payment gateway unreachable -- is PayGateway.java running?"},
        )
        return

    with STATE_LOCK:
        snapshot = dict(order)
    send_json(handler, 201, snapshot)


def receive_webhook(handler: BaseHTTPRequestHandler, raw_body: str) -> None:
    inc_counter("received")
    # Read the RAW bytes. The signature is over these exact bytes — if you parse and re-serialize
    # the JSON first, key order or spacing may change and the signature will never match.
    sig_header = handler.headers.get("QuickPay-Signature")

    if consume_flaky_failure():
        print("[webhook] pretending to be down (503)")
        send_json(handler, 503, {"error": "temporarily unavailable"})
        return

    # TODO(3): Verify the signature.  Header looks like:  t=1730000000,v1=ab12...ef
    #   - header missing or malformed                       -> 401
    #   - |now - t| > TOLERANCE_SECONDS                     -> 401 (stops replay of an old, stolen request)
    #   - expected = hmacHex(WEBHOOK_SECRET, t + "." + rawBody)
    #     compare with v1 using hmac.compare_digest(expected, v1)   <- constant time!
    #     mismatch                                          -> 401
    #   On any 401, also inc_counter("rejected").
    if not sig_header:
        inc_counter("rejected")
        send_json(handler, 401, {"error": "header missing or malformed"})
        return

    parts: dict[str, str] = {}
    for item in sig_header.split(","):
        if "=" not in item:
            inc_counter("rejected")
            send_json(handler, 401, {"error": "header missing or malformed"})
            return
        k, v = item.split("=", 1)
        parts[k.strip()] = v.strip()

    t_str = parts.get("t")
    v1 = parts.get("v1")
    if not t_str or not v1:
        inc_counter("rejected")
        send_json(handler, 401, {"error": "header missing or malformed"})
        return

    try:
        t = int(t_str)
    except ValueError:
        inc_counter("rejected")
        send_json(handler, 401, {"error": "header missing or malformed"})
        return

    now = int(time.time())
    if abs(now - t) > TOLERANCE_SECONDS:
        inc_counter("rejected")
        send_json(handler, 401, {"error": "timestamp outside tolerance"})
        return

    expected_sig = hmac_hex(WEBHOOK_SECRET, f"{t}.{raw_body}")
    if not hmac.compare_digest(expected_sig, v1):
        inc_counter("rejected")
        send_json(handler, 401, {"error": "signature mismatch"})
        return

    event = parse_json_object(raw_body)
    event_id = event.get("id")

    # TODO(4): Idempotency. Gateways deliver "at least once", so the same event WILL arrive twice.
    #   If event_id was already processed -> inc_counter("duplicates") and respond 200
    #   (200, not 409! A non-2xx would make the gateway retry a duplicate forever.)
    #   Hint: check and add event_id to PROCESSED_EVENTS under STATE_LOCK.
    is_duplicate = False
    if isinstance(event_id, str) and event_id:
        with STATE_LOCK:
            if event_id in PROCESSED_EVENTS:
                is_duplicate = True
            else:
                PROCESSED_EVENTS.add(event_id)

    if is_duplicate:
        inc_counter("duplicates")
        send_json(handler, 200, {"result": "duplicate"})
        return

    # TODO(5): Apply the event.
    #   data.orderId -> the order.  Unknown order -> still 200 (log it; retrying won't help).
    #   "payment.succeeded" -> status PAID       "payment.failed" -> status PAYMENT_FAILED
    #   Respond 200 {"result":"ok"} quickly. (Slow work like emails belongs in a background job.)
    event_type = event.get("type")
    data = event.get("data")
    if not isinstance(data, dict):
        print(f"[webhook] event {event_id} missing data object")
        send_json(handler, 200, {"result": "ok"})
        return

    order_id = data.get("orderId")
    if not isinstance(order_id, str) or not order_id:
        print(f"[webhook] event {event_id} missing data.orderId")
        send_json(handler, 200, {"result": "ok"})
        return

    with STATE_LOCK:
        order = ORDERS.get(order_id)
        if order is None:
            print(f"[webhook] unknown order {order_id} for event {event_id}")
        elif event_type == "payment.succeeded":
            order["status"] = "PAID"
        elif event_type == "payment.failed":
            order["status"] = "PAYMENT_FAILED"
        else:
            print(f"[webhook] unhandled event type {event_type} for order {order_id}")

    send_json(handler, 200, {"result": "ok"})




def route_request(handler: BaseHTTPRequestHandler, method: str, raw_body: str) -> None:
    path = urlparse(handler.path).path

    if path == "/orders" and method == "POST":
        create_order(handler, raw_body)
    elif path.startswith("/orders/") and method == "GET":
        order_id = path[len("/orders/") :]
        with STATE_LOCK:
            order = dict(ORDERS[order_id]) if order_id in ORDERS else None
        if order is None:
            send_json(handler, 404, {"error": "no such order"})
        else:
            send_json(handler, 200, order)
    elif path == "/webhooks/quickpay" and method == "POST":
        receive_webhook(handler, raw_body)
    elif path == "/stats" and method == "GET":
        send_json(
            handler,
            200,
            {
                "received": get_counter("received"),
                "duplicatesIgnored": get_counter("duplicates"),
                "rejected": get_counter("rejected"),
            },
        )
    else:
        send_json(handler, 404, {"error": "not found"})


class MerchantHTTPServer(ThreadingHTTPServer):
    daemon_threads = True


class MerchantRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        # Suppress default stderr access logs; route_request/send_json prints concise status lines.
        return

    def _handle_any(self, method: str) -> None:
        content_length_raw = self.headers.get("Content-Length")
        raw_body = ""
        if content_length_raw is not None:
            try:
                length = int(content_length_raw)
            except ValueError:
                send_json(self, 400, {"error": "Invalid Content-Length"})
                return
            if length < 0:
                send_json(self, 400, {"error": "Negative Content-Length"})
                return
            raw_body = self.rfile.read(length).decode("utf-8")

        try:
            route_request(self, method, raw_body)
        except TodoNotImplementedError as exc:
            send_json(self, 501, {"error": str(exc)})
        except BadRequestError as exc:
            send_json(self, 400, {"error": str(exc)})
        except Exception as exc:
            import traceback

            traceback.print_exc()
            send_json(self, 500, {"error": f"Server bug: {exc}"})

    def do_GET(self) -> None:
        self._handle_any("GET")

    def do_POST(self) -> None:
        self._handle_any("POST")

    def do_PUT(self) -> None:
        self._handle_any("PUT")

    def do_DELETE(self) -> None:
        self._handle_any("DELETE")

    def do_PATCH(self) -> None:
        self._handle_any("PATCH")


def main() -> None:
    global FLAKY_FAILURES_LEFT
    flaky = "--flaky" in sys.argv[1:]
    if flaky:
        with STATE_LOCK:
            FLAKY_FAILURES_LEFT = 2

    server = MerchantHTTPServer(("0.0.0.0", PORT), MerchantRequestHandler)
    mode_label = "  [FLAKY mode]" if flaky else ""
    print(f"QuickBite merchant on http://localhost:{PORT}{mode_label}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()