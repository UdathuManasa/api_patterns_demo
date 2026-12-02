# Exercise 03 --- Server-Sent Events (SSE): Python + Network-Level Study Notes

## 1. What are we building?

We are building a live order tracker.

An order moves through this lifecycle:

``` text
PLACED → ACCEPTED → PREPARING → OUT_FOR_DELIVERY → DELIVERED
```

The kitchen simulation changes the order status. A browser displays each
status as soon as it changes.

The important question is: **how does the browser learn that the status
changed?**

In Exercise 02, we used polling:

-   Short polling: the client repeatedly asks the server for the latest
    status.
-   Long polling: the client asks once, and the server holds the request
    until there is an update or timeout.
-   SSE: the browser opens an HTTP request, and the server keeps the
    response open and pushes multiple events through it.

SSE is one-way communication: **server → client**. The browser can still
send ordinary HTTP requests (for example, `POST /orders`) to initiate
actions.

------------------------------------------------------------------------

## 2. Big-picture architecture

``` text
                 HTTP POST /orders
Browser ---------------------------------> FastAPI server
   |                                           |
   |                                      Create order
   |                                      Save PLACED event
   |                                      Schedule kitchen
   |                                           |
   |  HTTP GET /orders/{id}/events             |
   |------------------------------------------>|
   |                                           |
   |        HTTP response headers              |
   |<------------------------------------------|
   |                                           |
   |       Response stays open                 |
   |                                           |
   |                                    Kitchen advances order
   |                                    Adds event to history
   |                                    notify_all()
   |                                           |
   |        SSE event bytes                     |
   |<------------------------------------------|
   |                                           |
   |        SSE event bytes                     |
   |<------------------------------------------|
   |                                           |
   |        SSE event bytes                     |
   |<------------------------------------------|
   |                                           |
   |        Final event: DELIVERED              |
   |<------------------------------------------|
   |                                           |
   |        Stream ends                         |
```

There are three important actors:

1.  **Browser:** uses JavaScript `EventSource` to open the SSE
    connection and listen for events.
2.  **FastAPI server:** owns the HTTP endpoint and streams event text to
    the browser.
3.  **Kitchen thread:** simulates order progress and updates shared
    order state.

The order's `history` is the source of truth for events. The kitchen
appends to it; the SSE handler reads from it.

------------------------------------------------------------------------

## 3. SSE is still HTTP --- what happens at the network level?

SSE does not introduce a new transport protocol. It uses HTTP over a TCP
connection (normally TLS as well when using HTTPS).

### Step-by-step connection lifecycle

Suppose the browser runs:

``` javascript
const es = new EventSource("/orders/ord_101/events");
```

#### Step 1 --- Browser opens a connection

The browser resolves the host, establishes a TCP connection if one is
not already available, and sends an HTTP request. With HTTPS, TLS
negotiation occurs too.

A simplified HTTP/1.1 request looks like:

``` http
GET /orders/ord_101/events HTTP/1.1
Host: localhost:8083
Accept: text/event-stream
Cache-Control: no-cache
```

The browser's `EventSource` implementation manages this request.
Application JavaScript does not manually read a socket.

#### Step 2 --- Server sends response headers

The FastAPI endpoint returns a `StreamingResponse` with headers such as:

``` http
HTTP/1.1 200 OK
Content-Type: text/event-stream; charset=utf-8
Cache-Control: no-cache
X-Accel-Buffering: no
```

The key header is:

``` http
Content-Type: text/event-stream
```

It tells the browser to interpret the response body as an SSE event
stream.

The server does **not** send one complete JSON document and finish the
response. It starts a response whose body will arrive in pieces over
time.

#### Step 3 --- The response body remains open

The server can now write an event:

``` text
id: 1
event: status
data: {"orderId":"ord_101","status":"PLACED","version":1}
```

Later, it can write another:

``` text
id: 2
event: status
data: {"orderId":"ord_101","status":"ACCEPTED","version":2}
```

And later:

``` text
id: 3
event: status
data: {"orderId":"ord_101","status":"PREPARING","version":3}
```

These are multiple chunks of one HTTP response body. They are not
separate HTTP requests.

The blank line after each event marks the end of that SSE event. It does
**not** mean the HTTP response has ended.

#### Step 4 --- TCP transports the bytes

At the application level, our generator yields text. The ASGI server
(Uvicorn) and operating system write the response bytes to the network.
TCP transports an ordered byte stream.

Important distinction:

-   An SSE event is an application-level message.
-   A TCP segment is a transport-level unit.
-   An HTTP chunk (when HTTP/1.1 chunked transfer encoding is used) is
    an HTTP framing unit.

There is no guarantee that one `yield` equals one TCP packet. The
runtime, operating system, and network can split or combine writes. The
browser's SSE parser reconstructs events using the SSE text format and
its blank-line delimiters.

#### Step 5 --- Browser dispatches the event

The browser parses the stream. For an event with:

``` text
event: status
data: {"status":"ACCEPTED"}
id: 2
```

JavaScript receives it through:

``` javascript
es.addEventListener("status", event => {
    console.log(event.lastEventId); // "2"
    console.log(event.data);        // JSON string
});
```

The application parses the JSON:

``` javascript
const order = JSON.parse(event.data);
```

The browser does not need to make another GET request to receive each
subsequent status.

#### Step 6 --- Stream ends

When the order reaches `DELIVERED`, our server sends the final event and
ends the response stream.

The browser's code calls:

``` javascript
es.close();
```

This explicitly stops the EventSource and prevents it from reconnecting.

**Connection reuse note:** SSE keeps one HTTP response open for the
duration of the stream. Whether the underlying TCP connection is reused
later depends on the HTTP version, browser, and connection lifecycle. Do
not assume that a closed SSE stream means the TCP connection is
permanently closed in every circumstance.

------------------------------------------------------------------------

## 4. The SSE wire format

SSE is plain UTF-8 text. A message can contain fields such as:

``` text
id: 2
event: status
data: {"orderId":"ord_101","status":"ACCEPTED","version":2}
```

  Field        Meaning
  ------------ --------------------------------------------------------------
  `id`         Event identifier. The browser remembers it for reconnection.
  `event`      Named event type. Here it is `status`.
  `data`       Payload. It is text; our payload happens to be JSON text.
  blank line   Ends the current event and allows it to be dispatched.

A comment begins with `:`:

``` text
: keep-alive
```

Comments are ignored by the browser's event listener. They can keep an
otherwise quiet stream active through intermediaries that close idle
connections.

An event can omit `event`, in which case the browser treats it as a
`message` event. Our code uses a named `status` event, so it listens
with `addEventListener("status", ...)`.

------------------------------------------------------------------------

## 5. Python implementation: the data model and kitchen

### 5.1 Imports and shared state

``` python
import json
import threading
import time
import random

from fastapi import FastAPI, HTTPException, Body, Header, Query
from fastapi.responses import HTMLResponse, Response, StreamingResponse

app = FastAPI()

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
```

`ORDERS` maps an order ID to its `TrackedOrder`.

`ORDERS_LOCK` protects access to the dictionary while an order is
created or looked up. Each order has its own condition lock to protect
that order's history.

This is an in-process learning example. A normal Python dictionary and
`threading.Condition` are not shared between multiple server processes
or machines. A multi-worker or multi-instance production system needs
shared event storage and coordination, such as a database or message
broker.

### 5.2 TrackedOrder and event history

``` python
class TrackedOrder:
    def __init__(self, order_id):
        self.id = order_id
        self.condition = threading.Condition()
        self.history = []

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

            self.record(len(self.history))
            self.condition.notify_all()

    def is_done(self):
        return len(self.history) == len(LIFECYCLE)
```

Why keep a list of history instead of only the current status?

Imagine this sequence:

1.  Browser receives event 1: `PLACED`.
2.  Browser disconnects.
3.  Kitchen advances through event 2 and event 3.
4.  Browser reconnects and says it last received event 1.

If the server only retained the latest status, it could not replay both
missing events. With history, the server can send events 2 and 3.

The version is also the event ID in this exercise:

-   First recorded status → version 1
-   Second recorded status → version 2
-   Third recorded status → version 3

The history list index and version are related: event ID `N` is stored
at `history[N - 1]`.

### 5.3 Why use a Condition?

The kitchen modifies history, while one or more SSE handlers may be
waiting for new entries.

`threading.Condition` combines a lock with a wait/notification
mechanism.

Kitchen side:

``` python
def advance(self):
    with self.condition:
        if self.is_done():
            return

        self.record(len(self.history))
        self.condition.notify_all()
```

The sequence is:

1.  Kitchen acquires the order's condition lock.
2.  Kitchen appends the next event.
3.  Kitchen calls `notify_all()` to wake waiters.
4.  Kitchen exits the `with` block and releases the lock.

`notify_all()` does not hand the lock to the waiting handlers. They wake
and then compete to reacquire the lock.

SSE handler side:

``` python
with order.condition:
    order.condition.wait_for(
        lambda: len(order.history) > last_sent
        or order.is_done(),
        timeout=15
    )
    new_entries = order.history[last_sent:]
```

`wait_for()` repeatedly checks the predicate. When the predicate is
false, it waits. During the wait, the condition releases its lock so the
kitchen can acquire it and append an event. After notification or
timeout, the waiting handler reacquires the lock before continuing.

This is the same key concept from long polling:

**Condition waiting releases the lock while waiting and reacquires it
before returning.**

Why use a `while`-style predicate instead of assuming one notification
means an event is available? Because a thread can wake due to a
notification, timeout, or spurious wakeup. The condition must always be
checked again.

### 5.4 Kitchen scheduling

``` python
def schedule_next_step(order, step_ms):
    delay = (step_ms * random.uniform(0.5, 1.5)) / 1000

    def kitchen_task():
        order.advance()

        if not order.is_done():
            schedule_next_step(order, step_ms)

    timer = threading.Timer(delay, kitchen_task)
    timer.daemon = True
    timer.start()
```

This is only a simulator. A timer runs the next kitchen transition after
a random delay. `advance()` records the event and notifies any SSE
handler waiting for it.

------------------------------------------------------------------------

## 6. TODO 1 --- format one SSE event

Java's `writeEvent()` TODO asked us to write the SSE protocol format and
flush it.

Python equivalent:

``` python
def write_event(event_id, event, data):
    return (
        f"id: {event_id}\n"
        f"event: {event}\n"
        f"data: {json.dumps(data)}\n\n"
    )
```

Suppose:

``` python
write_event(
    2,
    "status",
    {"orderId": "ord_101", "status": "ACCEPTED"}
)
```

It returns this string:

``` text
id: 2
event: status
data: {"orderId": "ord_101", "status": "ACCEPTED"}
```

Breakdown:

-   `id: 2` gives the event an ID.
-   `event: status` names the event.
-   `data: ...` contains the JSON-serialized payload.
-   `\n\n` ends the event.

Why JSON serialization? The SSE protocol transports text. `json.dumps()`
turns our Python dictionary into JSON text. On the browser side,
`JSON.parse(event.data)` converts that text back into a JavaScript
object.

Why does this function return a string instead of directly writing to a
socket? With FastAPI, `StreamingResponse` consumes an iterator or
generator. The generator yields response-body chunks; Uvicorn/ASGI
handles sending them to the client. We do not directly manipulate a
socket or manually flush an `OutputStream`.

------------------------------------------------------------------------

## 7. TODO 2 --- stream status changes

The Java `stream()` TODO is the core of the exercise. In Python, it is
split into:

1.  `stream_events()` --- validates the request and configures the HTTP
    response.
2.  `event_generator()` --- waits for events and yields their SSE text.

### 7.1 Look up the order and resume position

``` python
@app.get("/orders/{order_id}/events")
def stream_events(
    order_id: str,
    last_event_id_header: str | None = Header(
        default=None, alias="Last-Event-ID"
    ),
    last_event_id_query: int | None = Query(
        default=None, alias="lastEventId"
    ),
):
    with ORDERS_LOCK:
        order = ORDERS.get(order_id)

    if order is None:
        raise HTTPException(status_code=404, detail="Unknown order")
```

The browser can resume using the `Last-Event-ID` header. The demo page
also supports a query parameter because a newly constructed JavaScript
`EventSource` cannot set arbitrary request headers.

``` python
raw_last_id = (
    last_event_id_header
    if last_event_id_header is not None
    else last_event_id_query
)

try:
    last_sent = int(raw_last_id) if raw_last_id is not None else 0
except (TypeError, ValueError):
    raise HTTPException(status_code=400, detail="Invalid Last-Event-ID")
```

The header takes precedence. If neither is present, `last_sent` is zero,
meaning the client has not received any event yet.

### 7.2 Why return HTTP 204 when everything is complete?

``` python
with order.condition:
    if order.is_done() and last_sent >= len(order.history):
        return Response(status_code=204)
```

The browser's `EventSource` automatically reconnects after many
connection failures or normal stream endings. If the order is complete
and this client has already received every event, there is nothing more
to stream.

For SSE, HTTP 204 tells the EventSource client to stop reconnecting.

This is different from using 204 as a normal "no update yet" response in
a long-polling client. In this exercise, 204 is a terminal signal for an
already-completed stream.

### 7.3 The generator waits for new events

``` python
def event_generator():
    nonlocal last_sent

    while True:
        with order.condition:
            order.condition.wait_for(
                lambda: len(order.history) > last_sent
                or order.is_done(),
                timeout=15
            )

            new_entries = order.history[last_sent:]
            done = order.is_done()
```

`last_sent` is the most recent event ID sent by this stream.

For example, if `last_sent == 2`, then:

``` python
order.history[last_sent:]
```

means `order.history[2:]`, which starts at the third list item (event ID
3).

The code copies the new entries while holding the lock. It then exits
the `with` block, releasing the lock.

**Why copy under the lock and write outside it?**

Network writes can be slow. A browser might be slow, disconnected, or
behind a congested network. Holding the order lock during a network
write would prevent the kitchen from updating that order while the write
is blocked.

The safe pattern is:

1.  Lock.
2.  Check and copy shared state.
3.  Unlock.
4.  Perform network output.

### 7.4 Send a keep-alive comment if no event arrived

``` python
if not new_entries:
    if done:
        break

    yield ": keep-alive\n\n"
    continue
```

The handler waited for up to 15 seconds. If there is still no new event,
it yields an SSE comment.

A comment is ignored by the browser's application event listeners. It
can nevertheless create network traffic so an intermediary does not
consider the stream idle.

The timeout is not an exact promise that bytes arrive at precisely 15
seconds. Scheduling, lock reacquisition, server load, and network
buffering can affect timing.

### 7.5 Send every new event

``` python
for entry in new_entries:
    event_id = entry["version"]

    yield write_event(
        event_id,
        "status",
        entry
    )

    last_sent = event_id
```

Each `yield` gives a formatted SSE event to `StreamingResponse`. The
response stays open, so the generator can yield another event later.

If the browser was disconnected and reconnects with an older event ID,
`new_entries` can contain multiple missed events. The loop sends all of
them in order.

### 7.6 End after the final event

``` python
if done and last_sent >= len(order.history):
    break
```

Once the order is done and every stored event has been sent, the
generator exits. The response stream ends.

The browser's JavaScript sees `DELIVERED` and calls `es.close()`. That
is important because EventSource normally attempts to reconnect when a
stream ends unexpectedly.

### 7.7 Return StreamingResponse

``` python
return StreamingResponse(
    event_generator(),
    media_type="text/event-stream",
    headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    }
)
```

This tells FastAPI/Starlette to stream the generator's output as the
response body.

-   `text/event-stream`: identifies the SSE response.
-   `Cache-Control: no-cache`: asks caches not to serve a stale cached
    stream.
-   `X-Accel-Buffering: no`: tells Nginx not to buffer the response when
    this header is honored by the deployment.

For production, configure the reverse proxy, ingress, load balancer, and
server timeouts to support long-lived streaming responses. Disabling
buffering in the application response alone cannot override every
intermediary's configuration.

------------------------------------------------------------------------

## 8. Browser side --- EventSource

The browser API is built in. No WebSocket or SSE JavaScript package is
required.

``` javascript
const es = new EventSource("/orders/ord_101/events");

es.onopen = () => {
    console.log("Connected");
};

es.onerror = () => {
    console.log("Connection error; browser may reconnect");
};

es.addEventListener("status", event => {
    console.log("Event ID:", event.lastEventId);

    const order = JSON.parse(event.data);
    console.log("New status:", order.status);
});
```

### What does EventSource do for us?

1.  Starts the HTTP GET request.
2.  Parses the `text/event-stream` response.
3.  Dispatches events to the JavaScript handlers.
4.  Remembers the most recently received event ID.
5.  Attempts to reconnect if the connection drops.
6.  Sends `Last-Event-ID` on automatic reconnection when it has an ID to
    resume from.

A newly created `EventSource` object cannot set a custom `Last-Event-ID`
header. That is why the demo passes `?lastEventId=...` when manually
creating a fresh EventSource after a simulated disconnect.

### Automatic reconnect versus manual reconnect

These are different:

-   **Automatic reconnect:** the same EventSource object reconnects; the
    browser can send its remembered `Last-Event-ID`.
-   **Manual reconnect:** JavaScript closes the old object and
    constructs a new one. The new object has no previous in-memory event
    ID, so the demo passes `lastId` as a query parameter.

------------------------------------------------------------------------

## 9. Walk through a complete example

Assume the browser creates order `ord_101`.

### Initial state

The server creates the order and records:

``` json
{
  "orderId": "ord_101",
  "status": "PLACED",
  "version": 1
}
```

The history is:

``` text
history = [PLACED]
```

The browser opens:

``` http
GET /orders/ord_101/events?lastEventId=0
```

The server starts the SSE stream. Since history contains event 1, it
sends event 1.

### Kitchen advances

The kitchen calls `advance()`:

``` text
history = [
  PLACED,
  ACCEPTED
]
```

It calls `notify_all()`. The SSE handler wakes, reads the new entry and
yields event 2.

The browser receives `ACCEPTED` without making a new GET request.

### Browser disconnects after event 2

Suppose the network drops. The browser has received event ID 2.

Meanwhile, the kitchen adds:

``` text
history = [
  PLACED,
  ACCEPTED,
  PREPARING,
  OUT_FOR_DELIVERY
]
```

The browser reconnects from event ID 2. The server evaluates:

``` python
new_entries = order.history[2:]
```

It sends events 3 and 4. The browser catches up.

### Final status

Kitchen adds `DELIVERED`, event 5. Server sends event 5 and ends the
stream. The browser receives the final status and closes its
EventSource.

------------------------------------------------------------------------

## 10. Short polling vs long polling vs SSE vs WebSockets

  ------------------------------------------------------------------------------
  Feature         Short polling  Long polling   SSE              WebSocket
  --------------- -------------- -------------- ---------------- ---------------
  Communication   Client asks    Client asks;   Server pushes    Both directions
                  repeatedly     server waits                    

  Typical         HTTP           HTTP           HTTP             WebSocket
  transport                                                      protocol over
                                                                 TCP

  Request pattern Many completed Repeated       One long-lived   One long-lived
                  requests       pending        response         connection
                                 requests                        

  Server → client On next poll   When pending   Streamed events  Messages
  updates                        request                         
                                 responds                        

  Client → server New HTTP       New HTTP       Separate HTTP    Same WebSocket
  messages        requests       requests       requests         

  Reconnect logic Client repeats Client repeats EventSource can  Application
                  poll           request        reconnect        usually handles
                                                                 reconnect

  Good fit        Simple         Wait for one   Notifications,   Chat, games,
                  periodic       update         progress,        collaboration
                  refresh                       dashboards       
  ------------------------------------------------------------------------------

### Which should I choose?

Use SSE when updates are primarily from server to browser and a simple
HTTP streaming model is sufficient.

Use WebSockets when both sides need to send frequent messages over the
same connection.

SSE is not automatically better than polling. Long-lived streams consume
server, proxy, and connection resources. The choice depends on update
frequency, concurrency, infrastructure, and whether communication must
be bidirectional.

------------------------------------------------------------------------

## 11. Important edge cases and production considerations

### 11.1 Slow or disconnected clients

A client may stop reading or disconnect while the server is streaming.
The framework eventually encounters a send failure or cancellation.
Production code should ensure the generator exits and releases
resources.

Do not hold a shared order lock while waiting for a network send.

### 11.2 Reconnection does not itself guarantee durable delivery

The example stores history in memory. If the process restarts, all
orders and event history disappear.

For reliable recovery across restarts or multiple server instances,
persist events or state in shared storage. Event IDs need a meaningful
ordering and retention policy.

### 11.3 Multiple server workers

`threading.Condition` coordinates threads inside one Python process
only.

If the kitchen runs in worker A and the SSE request is served by worker
B, they do not share the same Python object or condition variable. Use a
shared event system such as Redis Pub/Sub or Streams, a message broker,
or a database-backed event log.

### 11.4 Proxy and load-balancer timeouts

An intermediary may close a quiet stream. Keep-alive comments can help,
but the interval must be shorter than relevant idle timeouts. Configure
proxy buffering and read timeouts appropriately.

### 11.5 Browser connection limits

Browsers and HTTP versions impose connection/stream limits. Under
HTTP/1.1, multiple SSE streams to the same origin can run into low
per-origin connection limits. HTTP/2 multiplexes streams and generally
improves this situation, subject to server and browser limits.

### 11.6 Authentication and CORS

Native browser `EventSource` supports cookies for same-origin requests
and has a `withCredentials` option for cross-origin credentialed
requests. It does not expose a general way to set arbitrary
authorization headers. Design authentication accordingly (for example,
secure cookies or a carefully designed short-lived URL token). Avoid
putting long-lived secrets in query strings.

### 11.7 Event IDs and replay policy

The server should validate event IDs and define what happens if a client
asks for an ID older than retained history. This learning exercise keeps
all events forever in memory; a production service needs retention and
an explicit recovery policy.

### 11.8 Async versus sync streaming

This exercise uses a synchronous generator and `threading.Condition` to
make the relationship with the Java locking example easy to see.
FastAPI/Starlette can run synchronous streaming iterators in a thread
pool.

At high concurrency, a thread-per-waiting-stream design can consume many
threads. An async implementation with `async def` generators and
`asyncio.Condition`, or a broker-backed async subscription, may scale
better. Do not mix `threading.Condition` blocking waits directly into an
async event loop.

------------------------------------------------------------------------

## 12. Run the exercise

Install dependencies:

``` powershell
pip install fastapi uvicorn
```

Save the implementation as `sse_server.py`, then run:

``` powershell
uvicorn sse_server:app --host 127.0.0.1 --port 8083
```

Open this in a browser:

``` text
http://127.0.0.1:8083
```

Click **Place order**. Watch the timeline update without refreshing the
page.

Create an order from PowerShell:

``` powershell
Invoke-RestMethod `
  -Uri http://127.0.0.1:8083/orders `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"stepMs":3000}'
```

To inspect the raw SSE response with curl:

``` powershell
curl.exe -N "http://127.0.0.1:8083/orders/ord_101/events"
```

`-N` disables curl's output buffering so streamed data is displayed as
it arrives. Use an actual order ID returned by the POST request.

------------------------------------------------------------------------

## 13. Java → Python concept mapping

  -----------------------------------------------------------------------
  Java exercise                       Python version
  ----------------------------------- -----------------------------------
  `HttpServer`                        FastAPI + Uvicorn

  `HttpExchange`                      FastAPI `Request` and response
                                      objects

  `ReentrantLock`                     `threading.Lock` (inside
                                      `Condition`)

  `Condition.await()`                 `Condition.wait()` / `wait_for()`

  `Condition.signalAll()`             `Condition.notify_all()`

  `OutputStream` writes               Generator `yield` consumed by
                                      `StreamingResponse`

  Scheduled executor                  `threading.Timer` in this
                                      simplified demo

  `ConcurrentHashMap`                 Python dictionary plus explicit
                                      lock

  Browser `EventSource`               Same browser API; JavaScript is not
                                      converted
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 14. Interview questions --- test yourself

Try answering these without looking at the notes.

1.  Is SSE a separate transport protocol, or does it use HTTP?
2.  What does `Content-Type: text/event-stream` tell the browser?
3.  Does every SSE event require a new HTTP request?
4.  What exactly does the blank line in the SSE format mean?
5.  Is one Python `yield` guaranteed to become one TCP packet?
6.  Why do we store event history instead of only the latest status?
7.  What is the purpose of `id` in an SSE event?
8.  How does `Last-Event-ID` help after a disconnect?
9.  Why does `Condition.wait_for()` release the lock while waiting?
10. Why do we copy the new history entries under the lock but send them
    after releasing it?
11. What does `: keep-alive` do? Does it create an application event?
12. Why can HTTP 204 stop EventSource from reconnecting?
13. What happens if the process restarts and the in-memory history is
    lost?
14. Why will a `threading.Condition` not coordinate two separate Uvicorn
    worker processes?
15. When would you choose WebSockets instead of SSE?

### Quick answers

1.  SSE is an application-level event-stream format carried over HTTP.
2.  It identifies the response body as an SSE stream.
3.  No. Multiple events can arrive in one response.
4.  It terminates one SSE event.
5.  No. HTTP/runtime/TCP framing is independent of generator yield
    boundaries.
6.  To replay events missed during disconnection.
7.  It identifies an event and supports resume.
8.  The server can send events after the last event the browser
    received.
9.  So another thread (the kitchen) can acquire the lock and update
    shared state.
10. To avoid blocking order updates during slow network output.
11. It is an SSE comment that can keep an idle stream active; it is not
    dispatched as an application event.
12. EventSource treats 204 as a signal not to reconnect.
13. The in-memory example loses the history; durable shared storage is
    needed.
14. Each process has separate memory and separate locks.
15. When the client and server both need to send frequent messages over
    the same connection.

------------------------------------------------------------------------

## 15. The mental model to remember

Think of SSE as:

1.  Browser opens one HTTP GET request.
2.  Server responds with `Content-Type: text/event-stream`.
3.  The HTTP response body stays open.
4.  The server writes event text whenever data changes.
5.  Browser parses each blank-line-terminated event and invokes
    JavaScript.
6.  Event IDs let the browser and server resume after a disconnect.
7.  When there is nothing to send for a while, the server can emit a
    comment as a keep-alive.
8.  When the stream is finished, the server ends it and the browser
    closes its EventSource.

**The key distinction from long polling:** long polling completes a
response for an update and the client makes another request. SSE keeps
one response open and sends many events through it.
