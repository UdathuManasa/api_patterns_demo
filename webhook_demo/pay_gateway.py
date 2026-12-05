from __future__ import annotations

import hashlib
import hmac
import json
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

# Exercise 05 — "QuickPay", a pretend payment gateway that SENDS webhooks.
#
# Run:  python pay_gateway.py                (http://localhost:8091)
#       python pay_gateway.py --duplicate    (delivers every event twice — real gateways do this!)
#
#   POST /payments  {"orderId":"ord_1","amount":499,"webhookUrl":"http://localhost:8092/webhooks/quickpay"}
#                   -> 202 Accepted {"paymentId":"pay_..","status":"PENDING"}
#                   ~1.5 s later the gateway POSTs an event to webhookUrl:
#                   payment.succeeded (amount <= 10000) or payment.failed (amount > 10000)
#   GET  /payments/{id}   -> current status (the "pull" fallback merchants use to reconcile)
#   GET  /deliveries      -> log of every webhook delivery attempt (watch the retries here)

PORT = 8091
# Shared with the merchant out-of-band (in real life: copied from the gateway dashboard).
WEBHOOK_SECRET = "whsec_quickbite_demo_123"
MAX_ATTEMPTS = 5

STATE_LOCK = threading.Lock()
duplicate_mode = False
PAYMENTS: dict[str, dict[str, Any]] = {}
DELIVERIES: list[dict[str, Any]] = []
SEQ = 5000


class BadRequestError(Exception):
    pass


class TodoNotImplementedError(NotImplementedError):
    pass


def next_seq() -> int:
    global SEQ
    with STATE_LOCK:
        SEQ += 1
        return SEQ


def record_attempt(event_id: str, attempt: int, result: Any) -> None:
    row: dict[str, Any] = {
        "eventId": event_id,
        "attempt": attempt,
        "result": result,
        "at": int(time.time() * 1000),
    }
    with STATE_LOCK:
        DELIVERIES.append(row)
    print(f"[webhook] {event_id} attempt {attempt} -> {result}")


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


def signature_header(body: str, unix_seconds: int) -> str:
    # TODO(1): Build the signature header so the merchant can prove the webhook came from us.
    #   Format:   t=<unixSeconds>,v1=<hex HMAC-SHA256 of  "<unixSeconds>.<body>"  using WEBHOOK_SECRET>
    #   e.g.      t=1730000000,v1=5f2b...e1
    #   Use hmac_hex(secret, message) above.
    #   (Why include the timestamp in what we sign? See README question 3.)
    message = f"{unix_seconds}.{body}"
    digest = hmac_hex(WEBHOOK_SECRET, message)
    return f"t={unix_seconds},v1={digest}"


def deliver_with_retries(url: str, event_id: str, json_payload: str) -> None:
    # TODO(2): Deliver the webhook, retrying with exponential backoff.
    #   for attempt = 1..MAX_ATTEMPTS:
    #     - POST json_payload to url with headers  Content-Type: application/json
    #                                             QuickPay-Signature: signature_header(json_payload, now in seconds)
    #       (sign on EVERY attempt — the timestamp must be fresh)
    #       use urllib.request.urlopen(..., timeout=5)  — slow merchants count as failures
    #     - record_attempt(event_id, attempt, status_code_or_error_message)
    #     - 2xx -> done, return
    #     - anything else (non-2xx, timeout, connection refused) -> sleep 1s, 2s, 4s, 8s... then try again
    #   After MAX_ATTEMPTS failures, print that the event was given up on (real gateways email you).
    body_bytes = json_payload.encode("utf-8")

    for attempt in range(1, MAX_ATTEMPTS + 1):
        now_seconds = int(time.time())
        sig = signature_header(json_payload, now_seconds)
        req = urllib.request.Request(
            url,
            data=body_bytes,
            headers={
                "Content-Type": "application/json",
                "QuickPay-Signature": sig,
            },
            method="POST",
        )

        succeeded = False
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                status = resp.status
                record_attempt(event_id, attempt, status)
                succeeded = 200 <= status < 300
        except urllib.error.HTTPError as exc:
            record_attempt(event_id, attempt, exc.code)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            record_attempt(event_id, attempt, str(exc))

        if succeeded:
            return

        if attempt < MAX_ATTEMPTS:
            backoff_seconds = 2 ** (attempt - 1)
            time.sleep(backoff_seconds)

    print(f"[webhook] {event_id} given up after {MAX_ATTEMPTS} attempts")

def _run_delivery(url: str, event_id: str, json_payload: str) -> None:
    try:
        deliver_with_retries(url, event_id, json_payload)
    except TodoNotImplementedError as exc:
        print(f"[webhook] {event_id} skipped: {exc}")
    except Exception as exc:
        import traceback

        traceback.print_exc()
        print(f"[webhook] {event_id} failed with unexpected error: {exc}")


def settle(payment: dict[str, Any], webhook_url: str) -> None:
    with STATE_LOCK:
        amount = int(payment["amount"])
        ok = amount <= 10_000
        payment["status"] = "SUCCEEDED" if ok else "FAILED"
        payment_id = payment["paymentId"]
        payment_snapshot = dict(payment)

    event_id = f"evt_{uuid.uuid4().hex[:8]}"
    event: dict[str, Any] = {
        "id": event_id,
        "type": "payment.succeeded" if ok else "payment.failed",
        "createdAt": int(time.time() * 1000),
        "data": payment_snapshot,
    }
    payload = json.dumps(event, separators=(",", ":"))
    print(f"[bank] {payment_id} {payment_snapshot['status']} -> sending {event_id}")

    threading.Thread(
        target=_run_delivery,
        args=(webhook_url, event_id, payload),
        daemon=True,
    ).start()

    with STATE_LOCK:
        is_dup = duplicate_mode

    if is_dup:
        threading.Thread(
            target=_run_delivery,
            args=(webhook_url, event_id, payload),
            daemon=True,
        ).start()


def create_payment(handler: BaseHTTPRequestHandler, raw_body: str) -> None:
    body = parse_json_object(raw_body)
    order_id = body.get("orderId")
    amount_val = body.get("amount")
    webhook_url = body.get("webhookUrl")

    if (
        not isinstance(order_id, str)
        or not order_id
        or isinstance(amount_val, bool)
        or not isinstance(amount_val, (int, float))
        or not isinstance(webhook_url, str)
        or not webhook_url
    ):
        send_json(handler, 400, {"error": "orderId, amount and webhookUrl are required"})
        return

    payment_id = f"pay_{next_seq()}"
    payment: dict[str, Any] = {
        "paymentId": payment_id,
        "orderId": order_id,
        "amount": int(amount_val),
        "status": "PENDING",
    }
    with STATE_LOCK:
        PAYMENTS[payment_id] = dict(payment)

    # The bank takes a moment. We answer NOW with 202 and tell the merchant later via webhook.
    timer = threading.Timer(1.5, settle, args=(payment, webhook_url))
    timer.daemon = True
    timer.start()

    send_json(handler, 202, payment)


def route_request(handler: BaseHTTPRequestHandler, method: str, raw_body: str) -> None:
    path = urlparse(handler.path).path

    if path == "/payments" and method == "POST":
        create_payment(handler, raw_body)
    elif path.startswith("/payments/") and method == "GET":
        payment_id = path[len("/payments/") :]
        with STATE_LOCK:
            payment = dict(PAYMENTS[payment_id]) if payment_id in PAYMENTS else None
        if payment is None:
            send_json(handler, 404, {"error": "no such payment"})
        else:
            send_json(handler, 200, payment)
    elif path == "/deliveries" and method == "GET":
        with STATE_LOCK:
            deliveries_snapshot = [dict(row) for row in DELIVERIES]
        send_json(handler, 200, deliveries_snapshot)
    else:
        send_json(handler, 200, {"service": "QuickPay", "try": "POST /payments, GET /deliveries"})


class GatewayHTTPServer(ThreadingHTTPServer):
    daemon_threads = True


class GatewayRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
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
    global duplicate_mode
    dup = "--duplicate" in sys.argv[1:]
    with STATE_LOCK:
        duplicate_mode = dup

    server = GatewayHTTPServer(("0.0.0.0", PORT), GatewayRequestHandler)
    mode_label = "  [DUPLICATE mode]" if dup else ""
    print(f"QuickPay gateway on http://localhost:{PORT}{mode_label}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()