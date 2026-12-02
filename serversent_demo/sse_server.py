
import json
import threading
import time
import random

from fastapi import FastAPI, HTTPException, Request, Body, Header, Query
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse


app = FastAPI()

PORT = 8083

LIFECYCLE = [
    "PLACED",
    "ACCEPTED",
    "PREPARING",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
]

ORDERS = {}
ORDERS_LOCK = threading.Lock()
SEQ = 100


# --------------------------------------------------
# Order tracking
# --------------------------------------------------

class TrackedOrder:

    def __init__(self, order_id):
        self.id = order_id

        # Protects history and coordinates kitchen + SSE clients
        self.condition = threading.Condition()

        # Stores every status change
        self.history = []

        # Initial event: PLACED
        with self.condition:
            self.record(0)

    def record(self, step):
        entry = {
            "orderId": self.id,
            "status": LIFECYCLE[step],
            "version": len(self.history) + 1,
            "changedAt": int(time.time() * 1000),
        }

        self.history.append(entry)

    def advance(self):
        with self.condition:

            if self.is_done():
                return

            # The next lifecycle index is the current history length
            self.record(len(self.history))

            # Wake all SSE clients waiting for a new event
            self.condition.notify_all()

    def is_done(self):
        return len(self.history) == len(LIFECYCLE)


# --------------------------------------------------
# Kitchen simulation
# --------------------------------------------------

def schedule_next_step(order, step_ms):

    delay = (step_ms * random.uniform(0.5, 1.5)) / 1000

    def kitchen_task():
        order.advance()

        if not order.is_done():
            schedule_next_step(order, step_ms)

    timer = threading.Timer(delay, kitchen_task)
    timer.daemon = True
    timer.start()


# --------------------------------------------------
# SSE event formatting
#TODO(1): Write ONE event in SSE wire format and flush it so the browser gets it NOW.
#
#  id: 3\n
#  event: status\n
#  data: {"status":"PREPARING",...}\n
#  \n                      <- the blank line ends the event
#
#That's the entire protocol. It's just text over a response that never ends.
# --------------------------------------------------

def write_event(event_id, event, data):
    """
    SSE wire format:

    id: 2
    event: status
    data: {"status":"ACCEPTED"}

    """

    return (
        f"id: {event_id}\n"
        f"event: {event}\n"
        f"data: {json.dumps(data)}\n\n"
    )


# --------------------------------------------------
# Home page
# --------------------------------------------------

HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>QuickBite SSE Tracker</title>
</head>
<body>
    <h1>QuickBite Live Order Tracker</h1>

    <button id="place">Place order</button>
    <button id="drop" disabled>Simulate network drop</button>

    <p id="conn">idle</p>

    <ol id="timeline"></ol>

    <h3>Raw events</h3>
    <pre id="raw"></pre>

    <script>
        let es;
        let orderId;
        let lastId = 0;

        const $ = id => document.getElementById(id);

        function connect() {

            // Start SSE connection and resume from last received event
            es = new EventSource(
                `/orders/${orderId}/events?lastEventId=${lastId}`
            );

            es.onopen = () => {
                $('conn').textContent = 'connected';
            };

            es.onerror = () => {
                $('conn').textContent = 'reconnecting...';
            };

            es.addEventListener('status', e => {

                lastId = Number(e.lastEventId);

                const data = JSON.parse(e.data);

                $('raw').textContent +=
                    `id: ${e.lastEventId}\\n` +
                    `event: status\\n` +
                    `data: ${e.data}\\n\\n`;

                const li = document.createElement('li');

                li.textContent =
                    `${data.status} - version ${data.version}`;

                $('timeline').appendChild(li);

                if (data.status === 'DELIVERED') {
                    es.close();
                    $('conn').textContent = 'done';
                    $('drop').disabled = true;
                }
            });
        }

        $('place').onclick = async () => {

            if (es) es.close();

            $('timeline').innerHTML = '';
            $('raw').textContent = '';
            lastId = 0;

            const response = await fetch('/orders', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({stepMs: 3000})
            });

            const result = await response.json();

            orderId = result.orderId;

            $('drop').disabled = false;

            connect();
        };

        $('drop').onclick = () => {

            es.close();

            $('conn').textContent = 'offline (5 seconds)';

            // Reconnect after 5 seconds
            setTimeout(connect, 5000);
        };
    </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def home():
    return HTML


# --------------------------------------------------
# Create order
# --------------------------------------------------

@app.post("/orders", status_code=201)
def create_order(body: dict = Body(default={})):
    global SEQ

    step_ms = body.get("stepMs", 3000)

    if not isinstance(step_ms, (int, float)) or isinstance(step_ms, bool) or step_ms <= 0:
        raise HTTPException(status_code=400, detail="stepMs must be positive")

    with ORDERS_LOCK:
        SEQ += 1
        order_id = f"ord_{SEQ}"

        order = TrackedOrder(order_id)
        ORDERS[order_id] = order

    schedule_next_step(order, step_ms)

    return {"orderId": order_id}


# --------------------------------------------------
# SSE stream
# --------------------------------------------------
'''
* TODO(2): Stream the order's status changes.
*
*   1. lastSent = value of the "Last-Event-ID" header, else the ?lastEventId= query param, else 0.
*   2. If the order is finished AND the client already has every event -> respond 204.
*      (204 is how SSE tells a browser "stop reconnecting". Otherwise EventSource retries forever.)
*   3. Set headers  Content-Type: text/event-stream  and  Cache-Control: no-cache,
*      then ex.sendResponseHeaders(200, 0)   // 0 = "body length unknown, keep streaming"
*   4. Loop:
*        - under the lock, wait (order.changed.await(15, SECONDS)) until history.size() > lastSent
*        - copy the new entries (history.subList(lastSent, size)) — then unlock before writing
*        - nothing new after 15 s? write the comment line ": keep-alive\n\n" and flush
*          (proxies close connections that look idle)
*        - send each new entry with writeEvent(os, version, "status", Json.write(entry))
*        - once the order is done and everything is sent -> close the stream
*   A client that disconnects shows up as an IOException on write — just let it end the method.
'''
@app.get("/orders/{order_id}/events")
def stream_events(
    order_id: str,
    last_event_id_header: str | None = Header(
        default=None,
        alias="Last-Event-ID"
    ),
    last_event_id_query: int | None = Query(
        default=None,
        alias="lastEventId"
    ),
):

    with ORDERS_LOCK:
        order = ORDERS.get(order_id)

    if order is None:
        raise HTTPException(status_code=404, detail="Unknown order")

    # Header takes precedence over query parameter
    raw_last_id = (
        last_event_id_header
        if last_event_id_header is not None
        else last_event_id_query
    )

    try:
        last_sent = int(raw_last_id) if raw_last_id is not None else 0
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid Last-Event-ID")

    if last_sent < 0:
        raise HTTPException(status_code=400, detail="Invalid Last-Event-ID")

    # If the order is done and client has received every event,
    # tell EventSource not to reconnect.
    with order.condition:
        if order.is_done() and last_sent >= len(order.history):
            return Response(status_code=204)

    def event_generator():

        nonlocal last_sent

        while True:

            # Step 1: Wait for a new event
            with order.condition:

                # Wait up to 15 seconds for a new status
                order.condition.wait_for(
                    lambda: len(order.history) > last_sent
                    or order.is_done(),
                    timeout=15
                )

                # Copy new events while holding the lock
                new_entries = order.history[last_sent:]

                done = order.is_done()

            # Lock has been released here.
            # Never hold the order lock while writing to the network.

            if not new_entries:

                if done:
                    break

                # SSE comment: keep the connection alive
                yield ": keep-alive\n\n"
                continue

            # Step 2: Send all new events
            for entry in new_entries:

                event_id = entry["version"]

                yield write_event(
                    event_id,
                    "status",
                    entry
                )

                last_sent = event_id

            # Step 3: Close after the final event
            if done and last_sent >= len(order.history):
                break

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        }
    )
