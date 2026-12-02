
# Exercise 02: Short Polling vs Long Polling

## 1. Objective

Understand how a client receives real-time status updates from a server using:

1. Short Polling
2. Long Polling

We simulate a food delivery application where a customer tracks an order.

The order progresses through these states:

```text
PLACED
   |
   v
ACCEPTED
   |
   v
PREPARING
   |
   v
OUT_FOR_DELIVERY
   |
   v
DELIVERED
```

The client continuously checks the server until the order reaches `DELIVERED`.

The purpose of this exercise is to understand:

- How HTTP polling works.
- Difference between short polling and long polling.
- How a server waits for changes.
- How Python threads work.
- How locks protect shared state.
- How `threading.Condition` coordinates threads.
- How `wait()`, `notify()` and `notify_all()` work.
- How timeouts work.
- Why a condition variable must be used with a `while` loop.

---

# 2. Architecture

There are three main components.

```text
                 POLLING CLIENT
                 polling_client.py
                       |
                       |
                 HTTP Requests
                       |
                       v
                TRACKING SERVER
                tracking_server.py
                       |
                       |
                 Shared Order State
                       |
                       v
                 KITCHEN WORKER
                 Background Thread
                       |
                       v
             Updates Order Status
```

### Polling Client

Responsible for:

- Creating an order.
- Sending GET requests.
- Receiving status updates.
- Tracking the last received version.
- Calculating notification lag.
- Counting unnecessary requests.
- Stopping when the order is delivered.

### Tracking Server

Responsible for:

- Creating orders.
- Maintaining order status.
- Handling short-polling requests.
- Handling long-polling requests.
- Waiting for status changes.
- Returning HTTP responses.

### Kitchen Worker

A background thread that simulates order preparation.

It updates the order periodically:

```text
PLACED -> ACCEPTED -> PREPARING
       -> OUT_FOR_DELIVERY -> DELIVERED
```

---

# 3. Understanding the Order Version

Every order has a version number.

Initially:

```python
order.version = 1
order.status = "PLACED"
```

Whenever the kitchen changes the order status:

```python
self.step += 1
self.version += 1
self.changed_at = int(time.time() * 1000)
```

Example:

| Status | Version |
|---|---:|
| PLACED | 1 |
| ACCEPTED | 2 |
| PREPARING | 3 |
| OUT_FOR_DELIVERY | 4 |
| DELIVERED | 5 |

Why do we need versions?

The client needs to know whether it has received a new update.

Suppose the client already knows version 2.

If the server returns version 2 again, nothing changed.

If the server returns version 3, a new update arrived.

The client uses:

```python
if current_version == last_version:
    wasted += 1
else:
    on_update(body, last_version)
    last_version = current_version
```

---

# 4. Short Polling

## What is short polling?

Short polling means the client repeatedly sends requests to the server at a fixed interval.

For example, every 2 seconds:

```text
Client                  Server
  |                        |
  |------ GET ------------>|
  |<----- PLACED -----------|
  |                        |
  |       Sleep 2 sec       |
  |                        |
  |------ GET ------------>|
  |<----- PLACED -----------|
  |                        |
  |       Sleep 2 sec       |
  |                        |
  |------ GET ------------>|
  |<----- ACCEPTED ---------|
  |                        |
```

The client controls when the next request is sent.

## Python implementation

```python
def short_poll(order_id, interval_ms):
    global requests_count, wasted

    last_version = 0

    while True:

        # 1. Ask the server for current order status
        response = send(
            "GET",
            f"/orders/{order_id}/status"
        )

        requests_count += 1

        # 2. Convert JSON response to Python dictionary
        body = response.json()

        current_version = int(body["version"])
        current_status = body["status"]

        # 3. Check whether the order changed
        if current_version == last_version:
            wasted += 1
        else:
            on_update(body, last_version)
            last_version = current_version

        # 4. Stop when order is delivered
        if current_status == "DELIVERED":
            break

        # 5. Wait before sending another request
        time.sleep(interval_ms / 1000)
```

## Understanding each step

### Step 1: Send GET request

```python
response = send(
    "GET",
    f"/orders/{order_id}/status"
)
```

Example:

```http
GET /orders/ord_101/status
```

The server immediately returns the current order status.

### Step 2: Parse the response

```python
body = response.json()
```

Example server response:

```json
{
    "orderId": "ord_101",
    "status": "PLACED",
    "version": 1,
    "changedAt": 1796200000000
}
```

`response.json()` converts the JSON response into a Python dictionary.

### Step 3: Compare versions

```python
if current_version == last_version:
    wasted += 1
```

If the version is unchanged, the request did not provide a new update.

### Step 4: Stop when delivered

```python
if current_status == "DELIVERED":
    break
```

The loop terminates when the order is delivered.

### Step 5: Sleep

```python
time.sleep(interval_ms / 1000)
```

The client waits before sending another request.

For example:

```python
short_poll(order_id, 2000)
```

Means polling every 2000 milliseconds, or 2 seconds.

## Short polling example

| Time | Server status | Version | Client action |
|---|---|---:|---|
| 0 sec | PLACED | 1 | Receives update |
| 2 sec | PLACED | 1 | Wasted request |
| 4 sec | ACCEPTED | 2 | Receives update |
| 6 sec | PREPARING | 3 | Receives update |
| 8 sec | PREPARING | 3 | Wasted request |
| 10 sec | DELIVERED | 5 | Receives update and stops |

Notice that the client might send multiple requests even when the order has not changed.

This is the main disadvantage of short polling.

---

# 5. Long Polling

## What is long polling?

Long polling is different from short polling.

Instead of immediately returning the current status, the server waits for a new update.

The client tells the server which version it already knows.

Example:

```http
GET /orders/ord_101/status?sinceVersion=1&timeoutMs=10000
```

Meaning:

- `sinceVersion=1`: The client already knows version 1.
- `timeoutMs=10000`: The server can wait up to 10 seconds.

The server waits until:

1. A newer version becomes available, or
2. The timeout expires.

## Python client implementation

```python
def long_poll(order_id):
    global requests_count, wasted

    last_version = 0

    while True:

        response = send(
            "GET",
            f"/orders/{order_id}/status"
            f"?sinceVersion={last_version}&timeoutMs=10000"
        )

        requests_count += 1

        # Server waited but no update arrived
        if response.status_code == 204:
            wasted += 1
            continue

        # New update arrived
        body = response.json()

        current_version = int(body["version"])
        current_status = body["status"]

        on_update(body, last_version)

        last_version = current_version

        if current_status == "DELIVERED":
            break
```

## Understanding the flow

Suppose the client already knows version 1.

It sends:

```http
GET /orders/ord_101/status?sinceVersion=1&timeoutMs=10000
```

The server checks:

```python
while order.version <= since_version:
    order.condition.wait(timeout=remaining)
```

If the current version is still 1, the server waits.

When the kitchen updates the order to version 2, the server wakes the waiting request and returns the new status.

The client receives HTTP 200 and immediately sends another request.

## What if no update arrives?

Suppose the timeout is 10 seconds.

No update arrives within 10 seconds.

The server returns:

```http
HTTP/1.1 204 No Content
```

The client executes:

```python
if response.status_code == 204:
    wasted += 1
    continue
```

`continue` starts the next iteration immediately.

The client does not need `time.sleep()` because the waiting happened on the server side.

---

# 6. Short Polling vs Long Polling

| Feature | Short Polling | Long Polling |
|---|---|---|
| Who controls waiting? | Client | Server |
| Request behavior | Repeated requests at fixed intervals | Server holds request until update or timeout |
| No update | Returns existing status | Waits, then returns 204 |
| Client sleep | Yes | No |
| Unnecessary requests | Usually more | Usually fewer |
| Server implementation | Simple | Requires waiting/notification mechanism |
| Resource usage | Many HTTP requests | Waiting requests occupy server resources |

## Visual comparison

### Short polling

```text
Client                  Server

GET -------------------->
    <-------------------- Current status

Sleep 2 seconds

GET -------------------->
    <-------------------- Current status

Sleep 2 seconds

GET -------------------->
    <-------------------- Updated status
```

### Long polling

```text
Client                  Server

GET -------------------->
                         |
                         | Wait for update
                         |
                         | Kitchen updates order
                         |
    <-------------------- Updated status

GET -------------------->
                         |
                         | Wait again
```

---

# 7. Understanding Python Synchronous Execution

An important question:

**Without async/await, can the client receive an update and move to the next step?**

Yes.

Our client uses the synchronous `requests` library.

Example:

```python
response = send("GET", "/orders/ord_101/status")

body = response.json()

on_update(body, last_version)

last_version = int(body["version"])
```

Python executes these statements sequentially.

1. Send HTTP request.
2. Wait for server response.
3. Receive response.
4. Parse JSON.
5. Process update.
6. Execute the next statement.

The `requests` library blocks the current thread until the HTTP response arrives or the request times out.

No `async/await` is necessary.

## Synchronous vs asynchronous

### Synchronous

```python
response = requests.get(url)

body = response.json()

print(body)
```

The current thread waits for the HTTP response.

### Asynchronous

```python
async with httpx.AsyncClient() as client:
    response = await client.get(url)

    body = response.json()

    print(body)
```

While waiting, the async event loop can run other coroutines.

Async is useful when handling many concurrent connections efficiently.

It is not mandatory for HTTP communication.

---

# 8. Understanding Locks and Condition Variables

This is one of the most important parts of the exercise.

Our tracking server uses:

```python
condition = threading.Condition()
```

A condition variable is used for coordination between threads.

It allows one thread to wait for a condition to become true while allowing another thread to update the shared state.

In our exercise:

- Long-polling request thread waits for a new order version.
- Kitchen thread updates the order version.
- Kitchen notifies waiting request threads.

## What is a lock?

A lock ensures that only one thread at a time executes a protected critical section.

Example:

```python
with self.condition:
    self.version += 1
```

Here, the condition's underlying lock is acquired.

When execution exits the `with` block, the lock is released.

Why do we need this?

Multiple threads might read or modify the same order.

We need to prevent inconsistent reads and concurrent updates.

---

# 9. Understanding condition.wait()

Consider:

```python
with order.condition:

    while order.version <= since_version:

        order.condition.wait(timeout=remaining)

    snapshot = order.snapshot()
```

Suppose:

```python
order.version = 1
since_version = 1
```

The condition:

```python
order.version <= since_version
```

Evaluates to:

```text
1 <= 1 -> True
```

The server must wait.

It executes:

```python
order.condition.wait(timeout=remaining)
```

### What exactly does wait() do?

It performs two operations:

1. Releases the underlying lock.
2. Puts the current thread into a waiting state.

This is very important.

The request thread is waiting, but it does NOT hold the lock.

This allows the kitchen thread to acquire the same lock and update the order.

### What happens after wait() finishes?

There are three possibilities:

1. Another thread calls `notify()` or `notify_all()`.
2. The timeout expires.
3. A spurious wakeup occurs.

In all cases, the waiting thread must reacquire the lock before `wait()` returns.

Then execution continues with the next statement.

Example:

```python
with order.condition:

    while order.version <= since_version:

        order.condition.wait(timeout=remaining)

    if order.version > since_version:
        snapshot = order.snapshot()
```

After wait returns, the `while` condition is checked again.

If the version is newer, the loop exits.

If not, the thread waits again or exits when the deadline expires.

---

# 10. What happens if the kitchen is holding the lock when wait() finishes?

This was an important concurrency question.

Suppose:

- Long-polling thread A is waiting.
- Kitchen thread B is updating the order.

The timeout expires for A.

But B currently owns the lock.

What happens?

```text
Thread A: Long-poll request
Thread B: Kitchen
```

Timeline:

```text
1. Thread A calls condition.wait().
2. Thread A releases the lock and waits.

3. Thread B acquires the lock.
4. Thread B updates the order.
5. Thread B calls notify_all().

6. Thread A wakes up.
7. Thread A tries to reacquire the lock.
8. But Thread B still owns the lock.

9. Thread A must wait for the lock.

10. Thread B exits its with block.
11. Thread B releases the lock.

12. Thread A acquires the lock.
13. condition.wait() returns.
14. Thread A checks the while condition.
15. Thread A proceeds.
```

### Important takeaway

A condition-variable timeout does not bypass lock ownership.

Even after timeout or notification, the waiting thread must reacquire the lock before continuing.

### Does timeout guarantee an HTTP response exactly at 10 seconds?

No.

The timeout controls how long `condition.wait()` waits.

If another thread holds the lock when the wait expires, the request thread must wait until it can reacquire that lock.

Therefore, the HTTP response can arrive slightly later than the configured timeout.

---

# 11. Understanding notify_all()

Kitchen worker:

```python
def advance(self):

    with self.condition:

        self.step += 1
        self.version += 1

        self.changed_at = int(time.time() * 1000)

        self.condition.notify_all()
```

What happens when Python executes:

```python
self.condition.notify_all()
```

It wakes up all threads currently waiting on that condition variable.

But it does NOT release the lock.

### Example: Two clients waiting

Suppose:

- Client A is waiting for version greater than 1.
- Client B is waiting for version greater than 1.
- Kitchen is updating the order.

When kitchen executes `notify_all()`:

```text
                 KITCHEN
                LOCK HELD
                    |
                    |
              notify_all()
                    |
             ---------------
             |             |
          Client A      Client B
          Woken up      Woken up
             |             |
             ---------------
                    |
          Both wait to reacquire
                    |
          Kitchen releases lock
                    |
             ---------------
             |             |
          Client A      Client B
             |
       Compete for lock
             |
       Execute one at a time
```

### Important distinction

`notify_all()` means:

Wake all waiting threads so they can compete to reacquire the lock.

It does NOT mean:

Immediately give the lock to every waiting thread.

Only one thread can hold the lock at a time.

### What if another kitchen update happens before a client gets the lock?

Suppose:

- Client A waits for version greater than 1.
- Client B waits for version greater than 1.
- Kitchen changes version 1 to version 2 and calls `notify_all()`.
- Before Client B gets the lock, kitchen changes version 2 to version 3.

Client B may observe version 3 directly.

It does not necessarily receive every intermediate version.

The condition is:

```python
while order.version <= since_version:
```

It checks whether the server has a version newer than the client's known version.

---

# 12. Why use while instead of if?

Correct implementation:

```python
with condition:

    while not desired_condition:
        condition.wait()
```

Incorrect pattern:

```python
with condition:

    if not desired_condition:
        condition.wait()
```

Why?

### Reason 1: Spurious wakeups

A thread can wake up even if nobody notified it.

It must check the condition again.

### Reason 2: Multiple waiting clients

Suppose 100 clients are waiting.

The kitchen calls:

```python
condition.notify_all()
```

All 100 threads wake up and compete for the lock.

Each thread must independently check whether its desired condition is true.

The standard pattern is:

```python
with condition:

    while order.version <= since_version:
        condition.wait(timeout=remaining)
```

Always recheck the shared condition after waking.

---

# 13. notify() vs notify_all()

| Method | Behavior |
|---|---|
| `notify()` | Wakes one waiting thread |
| `notify_all()` | Wakes all waiting threads |

Both methods require the calling thread to own the condition's lock.

Neither method releases the lock.

In our exercise, `notify_all()` makes sense because multiple clients might be waiting for updates to the same order.

---

# 14. sleep() vs condition.wait()

This is a very important distinction.

| Operation | Behavior |
|---|---|
| `time.sleep(10)` | Pauses the current thread but does not release a lock it already holds |
| `condition.wait(10)` | Releases the associated lock while waiting and reacquires it before returning |

Example:

```python
with condition:
    time.sleep(10)
```

The lock remains held during the sleep.

Other threads cannot acquire it.

Compare:

```python
with condition:
    condition.wait(timeout=10)
```

The lock is released while waiting.

Other threads can acquire the lock and update shared state.

This is why long polling uses condition variables instead of simply sleeping while holding the lock.

---

# 15. What happens when the long-poll timeout expires?

Suppose:

- Kitchen takes 20 seconds to update the order.
- Long-poll timeout is 10 seconds.

Timeline:

```text
0 seconds:
Client sends request with sinceVersion=1.

0-10 seconds:
Server waits for a new version.

10 seconds:
No update arrived.
Server returns HTTP 204.

10 seconds:
Client receives 204.
Client executes continue.
Client immediately sends another request.

10-20 seconds:
Server waits again.

20 seconds:
Kitchen updates order to version 2.
Kitchen calls notify_all().

Second request wakes up.
Server returns HTTP 200 with version 2.
```

Important:

The server does not keep one request alive for 20 seconds when the timeout is 10 seconds.

Instead:

```text
Request 1: 0s  -------- 10s -> 204

Request 2: 10s -------- 20s -> 200
```

The kitchen thread runs independently throughout this period.

The timeout of one HTTP request does not stop the kitchen from updating the order.

---

# 16. How does the server return the response?

Long-polling server logic:

```python
with order.condition:

    while order.version <= since_version:

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            break

        order.condition.wait(timeout=remaining)

    if order.version > since_version:
        snapshot = order.snapshot()
    else:
        snapshot = None

if snapshot is not None:
    return snapshot

return Response(status_code=204)
```

Two possible outcomes:

### Case A: Update arrives

```python
return snapshot
```

FastAPI converts the dictionary to JSON and returns HTTP 200.

### Case B: Timeout expires

```python
return Response(status_code=204)
```

FastAPI returns HTTP 204 No Content.

The client receives the response through:

```python
response = send("GET", ...)
```

Then it checks:

```python
if response.status_code == 204:
    wasted += 1
    continue
```

---

# 17. Notification Lag

The client also measures how quickly it discovers an update.

Server stores:

```python
changed_at = int(time.time() * 1000)
```

Client calculates:

```python
lag = int(time.time() * 1000) - changed_at
```

Example:

```text
Server updated order: 10:00:00
Client received update: 10:00:02

Notification lag = 2000 ms
```

Short polling may have higher lag because the client waits for its next polling interval.

Long polling can return the update as soon as the server detects the change, subject to scheduling and network latency.

---

# 18. Missed Updates

Suppose the client receives:

```text
Version 2 = ACCEPTED
```

But the next response is:

```text
Version 4 = OUT_FOR_DELIVERY
```

The client missed version 3.

Calculation:

```python
if previous_version > 0 and version > previous_version + 1:

    missed += version - previous_version - 1
```

Here:

```text
missed = 4 - 2 - 1
missed = 1
```

This helps measure whether the client observes every state transition.

Long polling does not guarantee that every intermediate version is delivered if multiple updates occur before the client processes a response.

---

# 19. Running the Exercise

## Install dependencies

```powershell
pip install fastapi uvicorn requests
```

## Terminal 1: Start the server

```powershell
python tracking_server.py
```

Server runs on:

```text
http://localhost:8082
```

## Terminal 2: Run short polling

```powershell
python polling_client.py short 2000
```

This polls every 2 seconds.

## Terminal 2: Run long polling

```powershell
python polling_client.py long
```

This uses a 10-second long-poll timeout.

Run the experiments multiple times and compare:

- Total requests.
- Wasted requests.
- Notification lag.
- Missed updates.

---

# 20. Interview Questions and Answers

## Q1. What is short polling?

Short polling means a client repeatedly requests the server at a fixed interval to check for updates.

## Q2. What is long polling?

Long polling means the server holds an HTTP request until a new update becomes available or a timeout expires.

## Q3. Why is long polling more efficient than short polling?

It reduces unnecessary repeated requests when no new information is available.

However, waiting requests still consume server resources.

## Q4. Without async/await, can the client receive updates?

Yes.

The `requests` library is synchronous. The client thread waits for the response, receives it, and continues executing the next statement.

Async/await is not mandatory for HTTP communication.

## Q5. Why does long polling not use time.sleep() in the client?

The server performs the waiting.

Once the server responds, the client can immediately send another request.

## Q6. What does condition.wait() do?

It releases the condition's underlying lock and puts the current thread into a waiting state.

When notified or timed out, it reacquires the lock before returning.

## Q7. Does condition.wait() hold the lock while waiting?

No.

It releases the lock while waiting and reacquires it before returning.

## Q8. What happens after condition.wait() finishes?

The waiting thread:

1. Reacquires the lock.
2. Continues executing after `wait()`.
3. Rechecks the while condition.
4. Either proceeds or waits again.

## Q9. What if another thread owns the lock when wait() finishes?

The waiting thread cannot continue immediately.

It must wait until the current lock owner releases the lock.

Then it reacquires the lock and continues.

## Q10. What does notify_all() do?

It wakes all threads currently waiting on the condition variable.

It does not release the lock.

The awakened threads must compete to reacquire the lock.

## Q11. Does notify_all() give the lock to every thread simultaneously?

No.

Only one thread can own the lock at a time.

The waiting threads acquire it one after another.

## Q12. Why do we use while instead of if with condition.wait()?

Because of spurious wakeups and multiple waiting threads.

A thread must recheck whether the desired condition is actually true after waking.

## Q13. What happens if the timeout expires but the kitchen holds the lock?

The request thread wakes but cannot proceed until it reacquires the lock.

The response may arrive slightly later than the configured timeout.

## Q14. What happens if kitchen updates the order after the long-poll timeout?

The first request returns HTTP 204.

The client immediately sends another request.

The new request waits and can receive the subsequent update.

## Q15. Why do we need a version number?

It allows the client to determine whether the server has a newer state than the client already knows.

## Q16. Can long polling miss intermediate updates?

Yes.

If the order changes multiple times before the client observes the latest version, it may receive version 4 without having seen version 3.

## Q17. Difference between time.sleep() and condition.wait()?

`time.sleep()` pauses a thread but does not release an already-held lock.

`condition.wait()` releases the associated lock while waiting and reacquires it before returning.

## Q18. Why do we need a lock around order updates?

Multiple threads may access shared order state.

The lock protects the state from concurrent modifications and inconsistent reads.

## Q19. Is long polling the same as WebSockets?

No.

Long polling uses repeated HTTP requests.

WebSockets establish a persistent, bidirectional connection through which both client and server can send messages.

## Q20. What are the limitations of long polling?

- Waiting requests occupy server-side resources.
- Timeouts cause reconnect requests.
- More complicated concurrency management.
- Proxy and load-balancer timeout considerations.
- It is not as efficient as a persistent event-driven connection for some high-volume real-time systems.

---

# 21. Important Concepts to Remember

| Concept | Remember |
|---|---|
| Short polling | Client repeatedly asks at fixed intervals |
| Long polling | Server waits for an update |
| `requests.get()` | Synchronous HTTP request |
| `async/await` | Enables cooperative non-blocking execution |
| Lock | Protects shared state |
| `Condition.wait()` | Releases lock while waiting |
| `Condition.notify()` | Wakes one waiting thread |
| `Condition.notify_all()` | Wakes all waiting threads |
| `while` loop | Rechecks the condition after waking |
| Timeout | Limits how long the request waits |
| HTTP 200 | New status response |
| HTTP 204 | No update before timeout |
| Version | Identifies the order state revision |

---

# 22. The Most Important Mental Model

Remember these five points:

1. The client sends an HTTP request and waits for a response.
2. In short polling, the server responds immediately, and the client sleeps before requesting again.
3. In long polling, the server waits for a new version using `Condition.wait()`.
4. `Condition.wait()` releases the lock while waiting and reacquires it before returning.
5. `notify_all()` wakes waiting threads, but does not release the lock or transfer ownership of it.

The standard condition-variable pattern is:

```python
with condition:

    while not desired_condition:

        condition.wait(timeout=remaining)

    # Desired condition is now true.
    # Read shared state while holding the lock.
    snapshot = order.snapshot()
```

This pattern is fundamental to concurrent programming, producer-consumer systems, and backend request coordination.

---

# 23. Production Considerations

This exercise uses synchronous FastAPI endpoints and Python threads for learning.

A synchronous long-polling endpoint occupies a worker thread while waiting.

For high-concurrency production applications, consider:

- Async endpoints with `asyncio.Condition` or another async coordination mechanism.
- Event-driven messaging.
- Server-Sent Events (SSE) for server-to-client streaming.
- WebSockets for bidirectional communication.
- Message brokers for distributed event delivery.

Also remember:

- An in-memory lock protects data only within one process.
- Multiple application workers do not automatically share Python locks or dictionaries.
- Production systems need shared coordination, such as a database, Redis, or a message broker, depending on the design.

---

**End of Exercise 02 — Short Polling vs Long Polling**

## Does the connection always remain open?
Not necessarily.

There are some important network considerations:
- TCP: Usually remains established while the request is pending.
- HTTP/1.1: The connection can be reused for subsequent requests if keep-alive is enabled.
- HTTP/2: Multiple HTTP streams can share one TCP connection.
- Reverse proxy/load balancer: May close a request if its configured timeout is shorter than your long-poll timeout.
- Network failure: The connection can drop before the response arrives.
For example, if your long-poll timeout is 30 seconds but your reverse proxy has a 15-second timeout, the proxy might terminate the request first.
## Important distinction: Long polling vs WebSockets
Feature	             Long polling	                         WebSocket
Connection	    HTTP request remains pending	    Persistent upgraded connection
Communication	Client requests, server responds	Both sides can send messages
Server update	Response completes request	         Server sends a message
After update	Client sends another request	      Connection remains open