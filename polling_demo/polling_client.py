
import sys
import time
import re
import json
from datetime import datetime

import requests


BASE = "http://localhost:8082"

# Scorecard
requests_count = 0
wasted = 0
missed = 0
lags = []


def main():
    global requests_count

    mode = sys.argv[1] if len(sys.argv) > 1 else "short"
    interval_ms = int(sys.argv[2]) if len(sys.argv) > 2 else 2000

    # Place an order (this request is not counted)
    created = send("POST", "/orders", "{}").json()

    order_id = created["orderId"]

    print(
        f"Placed order {order_id} -- "
        f"tracking with {mode.upper()} polling --"
        f"Milli seconds {interval_ms}\n"
    )

    requests_count = 0

    start = time.time()

    if mode == "long":
        long_poll(order_id)
    else:
        short_poll(order_id, interval_ms)

    avg_lag = int(sum(lags) / len(lags)) if lags else 0

    print(f"\n================ SCORECARD ({mode}) ================")
    print(f"Total time          : {time.time() - start:.1f} s")
    print(f"HTTP requests       : {requests_count}")
    print(f"Wasted requests     : {wasted} (no news)")
    print(f"Avg notice delay    : {avg_lag} ms (how stale the UI was)")
    print(f"Missed status steps : {missed}")


# --------------------------------------------------
# TODO 2: Short polling
# --------------------------------------------------

def short_poll(order_id, interval_ms):
    global requests_count, wasted

    last_version = 0

    while True:
        # 1. Ask the server for the latest order status
        response = send(
            "GET",
            f"/orders/{order_id}/status"
        )

        requests_count += 1

        body = response.json()

        current_version = int(body["version"])
        current_status = body["status"]

        # 2. Check whether anything changed
        if current_version == last_version:
            wasted += 1
        else:
            # 3. New update received
            on_update(body, last_version)

            last_version = current_version

        # 4. Stop when the order is delivered
        if current_status == "DELIVERED":
            break

        # 5. Wait before polling again
        time.sleep(interval_ms / 1000)
# --------------------------------------------------
# TODO 3: Long polling
# --------------------------------------------------

def long_poll(order_id):
    global requests_count, wasted

    last_version = 0

    while True:
        # 1. Ask the server to wait for a newer version
        response = send(
            "GET",
            f"/orders/{order_id}/status"
            f"?sinceVersion={last_version}&timeoutMs=10000"
        )

        requests_count += 1

        # 2. Server did not receive an update within 10 seconds
        if response.status_code == 204:
            wasted += 1
            continue

        # 3. Server returned a new update
        body = response.json()

        current_version = int(body["version"])
        current_status = body["status"]

        on_update(body, last_version)

        last_version = current_version

        # 4. Stop when delivered
        if current_status == "DELIVERED":
            break

# ---------------- Given helpers ----------------

def on_update(body, previous_version):
    global missed

    version = int(body["version"])

    lag = int(time.time() * 1000) - int(body["changedAt"])

    if previous_version > 0 and version > previous_version + 1:
        skipped = version - previous_version - 1
        missed += skipped

        print(f"   !! skipped {skipped} status change(s) between polls")

    lags.append(lag)

    current_time = datetime.now().strftime("%H:%M:%S")

    print(
        f"{current_time}  "
        f"{body['status']:<17} "
        f"v{version}   "
        f"(noticed {lag:4d} ms late)"
    )


def send(method, path, body=None):
    url = BASE + path

    response = requests.request(
        method=method,
        url=url,
        data=body,
        timeout=40
    )

    if response.status_code >= 400:
        raise RuntimeError(
            f"HTTP {response.status_code}: {response.text}"
        )

    return response


if __name__ == "__main__":
    main()
