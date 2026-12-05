# WebSocket keeps a connection open for a long time so two sides can communicate whenever they want. But the two people don't connect directly to each other. They communicate through a server.

### 1. How two people chat using WebSocket
For example:
1. Ravi connects to the server.
2. Asha connects to the server.
3. Server puts both connections into room ord_42.
4. Ravi sends "Hello Asha".
5. Server receives Ravi's message and sends it to Asha.
6. Asha can reply through her existing connection.

Important: There are two separate connections:
- Ravi ↔ Server
- Asha ↔ Server
There is no direct Ravi ↔ Asha connection.

### 2. What makes WebSocket different from REST and SSE?

Feature     	            REST	                SSE	    WebSocket
Connection	     Usually short-lived request    Long-lived	Long-lived
Server → Client	 Response	                     Yes	     Yes
Client → Server	 New request	               New request	Same connection
Communication	 Request/response	           One-way stream	Two-way

Think of WebSocket as keeping a phone call open. Both people can speak whenever they want.

### 3. Now understand your server TODOs
Forget the implementation details for a moment. Your server has four responsibilities.

## TODO 1 — accept_key()
Handshake
Ravi first asks the server: "Can we upgrade this HTTP connection to WebSocket?"

The server must calculate a special response value using the client's Sec-WebSocket-Key.

Your task: Understand how the server completes the WebSocket handshake.

Learn these:
- hashlib.sha1()
- base64.b64encode()
Don't worry about rooms or messages here.



## TODO 2 — on_open(client)
Joining a room
Ravi's WebSocket connection is now established.

The server needs to remember Ravi so it can send messages to him later.

For example:
ROOMS = {    "ord_42": [ravi_client, asha_client]}



Your task: Add the new client to the correct room and notify existing members.

Learn:
- Python dictionaries
- Lists
- threading.Lock / with



## TODO 3 — on_message(client, text)
Most important
Ravi sends a message. The server receives the text.

Suppose the text is:
{"type": "message", "text": "Hello Asha"}


Your task:
1. Convert JSON text into a Python dictionary.
2. Check its type.
3. If it's a message, prepare a message to broadcast.
4. Send it to everyone else in the same room.
Learn:
- json.loads()
- dict.get()
- json.dumps()
- broadcast() — already provided in your file.
You do NOT need to implement the network sending logic from scratch; the helper does it.



## TODO 4 — on_close(client)
Leaving a room
Ravi closes his chat connection.

The server must:
- Remove Ravi from the room.
- Remove the room if nobody is left.
- Notify the remaining members that Ravi left.
Learn:
- list.remove()
- dict.pop()
- if not list
- Locking while modifying shared data.


1. Client connects

Ravi opens ws://localhost:8084/chat?order=ord_42&user=Ravi


2. Server performs handshake

accept_key() — TODO 1


3. Client joins room

on_open() — TODO 2


4. Client sends messages

on_message() — TODO 3

Server forwards messages to other clients.


5. Client disconnects

on_close() — TODO 4


    Order	                Concept	What to understand
1	WebSocket handshake     How HTTP upgrades to WebSocket
2	SHA1 + Base64	        How the server calculates the handshake response
3	Dictionary and list	    How clients are stored in rooms
4	JSON	                How messages are represented
5	Broadcasting	        How one received message reaches multiple clients
6	Asyncio	               How sending and receiving happen concurrently
7	Locks and threads	   How multiple connections safely access shared rooms



# Exercise 04 --- WebSockets: Chat Server, Client & System Design

## 1. What we built

We converted a Java WebSocket chat exercise into Python:

-   `chat_server.py`: raw TCP socket server. It handles the HTTP Upgrade
    handshake, WebSocket frames, client connections and chat rooms.
-   `chat_client.py`: Python client using the `websockets` library.
-   Room IDs group clients, for example `ord_42`.

Run three terminals:

``` powershell
pip install websockets
python chat_server.py
python chat_client.py ord_42 Ravi
python chat_client.py ord_42 Asha
```

Both clients must use the same room ID. This is a learning exercise, not
a production-ready WebSocket server.

## 2. What is WebSocket?

WebSocket provides a persistent, full-duplex connection between a client
and a server. Persistent means it stays open; full-duplex means both
sides can send messages whenever they need to.

Chat users do not normally connect directly to each other. Each user has
a separate connection to the server:

``` text
Ravi  <------ WebSocket ------> Chat Server
Asha  <------ WebSocket ------> Chat Server
```

When Ravi sends a message, the server receives it and forwards it over
Asha's connection.

### REST vs SSE vs WebSocket

  ------------------------------------------------------------------------
  Feature           REST               SSE               WebSocket
  ----------------- ------------------ ----------------- -----------------
  Typical           Request/response   Long-lived HTTP   Long-lived
  connection                           response          connection

  Server to client  Response           Continuous stream Yes

  Client to server  New request        Usually separate  Same connection
                                       request           

  Communication     Request/response   One-way stream    Two-way
  ------------------------------------------------------------------------

Analogy: REST is sending a letter; SSE is listening to a broadcast;
WebSocket is keeping a phone call open.

## 3. WebSocket lifecycle and handshake

A WebSocket connection commonly begins with an HTTP request asking to
upgrade the connection:

``` http
GET /chat HTTP/1.1
Host: localhost:8084
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Key: <random-value>
Sec-WebSocket-Version: 13
```

The server responds with `101 Switching Protocols` and a
`Sec-WebSocket-Accept` value. After that, WebSocket frames travel over
the same TCP connection. It is no longer an ordinary HTTP
request/response exchange.

### Why start with HTTP?

The HTTP Upgrade handshake reuses familiar web infrastructure: browsers
know how to initiate HTTP connections, and compatible proxies, gateways
and load balancers can support the upgrade. Secure WebSockets (`wss://`)
commonly use port 443, like HTTPS. This does not mean everything on the
internet is built on HTTP; many protocols exist.

### How `Sec-WebSocket-Accept` is calculated

1.  Append the WebSocket GUID to the client's `Sec-WebSocket-Key`.
2.  Calculate the SHA-1 digest.
3.  Base64-encode the raw digest.
4.  Decode the Base64 bytes into a string for the HTTP header.

``` python
text_bytes = text.encode("utf-8")
digest = hashlib.sha1(text_bytes).digest()
accept_value = base64.b64encode(digest).decode("utf-8")
```

-   `.encode()`: string to bytes, because SHA-1 operates on bytes.
-   `.digest()`: returns raw hash bytes.
-   `base64.b64encode()`: returns Base64 bytes.
-   `.decode()`: converts those bytes to a string.

Do not use `.hexdigest()` here. The handshake requires Base64 of the raw
SHA-1 digest, not a hexadecimal string.

## 4. Why client-to-server frames are masked

-   Client-to-server frames must be masked.
-   Server-to-client frames do not need to be masked.
-   Masking uses a 4-byte key and XORs the payload bytes; the server
    applies the same key to recover the payload.
-   Masking is not encryption and does not hide the message.

Masking was designed to reduce the risk of intermediary proxies
misinterpreting browser-generated WebSocket traffic as HTTP traffic,
which could contribute to cache-poisoning attacks. Use `wss://` and TLS
for encryption.

Keep the terms separate: - Bits: digital representation of data. -
Encoding: transforming data into another representation. - Masking:
WebSocket frame payload XOR operation. - Encryption: protecting
confidentiality, provided by TLS in `wss://`.

## 5. Server TODOs

The server maintains a mapping from room IDs to connected client
objects:

``` python
ROOMS = {
    "ord_42": {asha_client, ravi_client}
}
```

A `Client` object represents one user's active connection.

### TODO 1 --- `accept_key(sec_websocket_key)`

Calculate the `Sec-WebSocket-Accept` value for the handshake. Concepts:
`str.encode()`, `hashlib.sha1()`, `.digest()`, `base64.b64encode()` and
`.decode()`.

### TODO 2 --- `on_open(client)`

Add the new client to the correct room and notify existing room members.

``` python
def on_open(client):
    with ROOMS_LOCK:
        room_clients = ROOMS.setdefault(client.room, set())
        online_users = [c.user for c in room_clients]
        room_clients.add(client)

    message = {
        "type": "system",
        "text": f"{client.user} joined",
        "online": online_users
    }

    broadcast(
        room=client.room,
        message=message,
        except_client=client
    )
```

Capture `online_users` before adding the new client, so the joining user
is not listed as someone who was already online. Pass
`except_client=client`, not `client.user`, because the provided
`broadcast()` compares client objects using `is`.

### TODO 3 --- `on_message(client, text)`

Requirements: - For `{"type":"message","text":"..."}`: ignore blank
text; otherwise broadcast to **everyone, including sender**, with
`from`, `text` and a millisecond timestamp `at`. - For
`{"type":"typing"}`: broadcast to everyone **except sender**. - For
unknown types: send an error to that client.

``` python
def on_message(client, text):
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        client.send(json.dumps({
            "type": "error",
            "text": "invalid JSON"
        }))
        return

    message_type = data.get("type")

    if message_type == "message":
        message_text = data.get("text", "").strip()
        if not message_text:
            return

        message = {
            "type": "message",
            "from": client.user,
            "text": message_text,
            "at": int(time.time() * 1000)
        }
        # No except_client: assignment says everyone, including sender.
        broadcast(room=client.room, message=message)

    elif message_type == "typing":
        message = {
            "type": "typing",
            "from": client.user
        }
        broadcast(
            room=client.room,
            message=message,
            except_client=client
        )

    else:
        client.send(json.dumps({
            "type": "error",
            "text": "unknown message type"
        }))
```

`time.time()` returns seconds since the Unix epoch. Multiplying by 1000
converts it to milliseconds.

Why does the sender see their own normal message? The assignment says to
broadcast normal messages to everyone. Since `except_client` is omitted,
the server sends the broadcast echo back to the sender.

### TODO 4 --- `on_close(client)`

Remove the client, delete an empty room and notify remaining members.

``` python
def on_close(client):
    with ROOMS_LOCK:
        room_clients = ROOMS.get(client.room)
        if room_clients is None:
            return

        room_clients.discard(client)
        online_users = [c.user for c in room_clients]

        if not room_clients:
            del ROOMS[client.room]

    message = {
        "type": "system",
        "text": f"{client.user} left",
        "online": online_users
    }
    broadcast(room=client.room, message=message)
```

-   `ROOMS.get()`: retrieve a room if it exists.
-   `set.discard()`: remove without error if the client is absent.
-   `if not room_clients`: check whether the room is empty.
-   `del`: remove an empty room.
-   Capture `online_users` while holding the lock; do not iterate over a
    shared mutable set after releasing it.

### Why `ROOMS_LOCK`?

Multiple client threads may modify the shared room map simultaneously. A
lock protects shared state while it is read or modified. Keep the
critical section short; do not hold the lock while performing slow
network sends.

### What does `broadcast()` do?

The provided helper serializes the dictionary with `json.dumps()`,
copies the room's client set under the lock, then sends the JSON payload
to each recipient. It skips `except_client` if supplied. Since it uses
`other is except_client`, pass the actual client object.

## 6. Client TODOs

The client has two responsibilities at the same time:

1.  Listen for incoming server messages.
2.  Read terminal input and send messages.

### TODO 5a --- receive messages

``` python
async def receive_messages(websocket):
    try:
        async for message in websocket:
            data = json.loads(message)
            print(data)
    except websockets.ConnectionClosed:
        print("Disconnected from server.")
```

`async for` waits for incoming messages without blocking the entire
event loop.

### TODO 5b --- connect and send

The main function should: 1. Build the WebSocket URL. 2. Connect using
`websockets.connect(uri)`. 3. Start the receive loop using
`asyncio.create_task()`. 4. Read terminal input using
`await asyncio.to_thread(input, "")`. 5. Send JSON using
`await websocket.send(...)`. 6. Close on `/quit` using
`await websocket.close()`.

The receive loop runs in the background while the main coroutine waits
for terminal input. This lets a message arrive while the user is typing.

Useful concepts: - `asyncio.create_task()`: run a coroutine
concurrently. - `asyncio.to_thread()`: run blocking input outside the
event loop. - `await`: wait for an asynchronous operation. -
`asyncio.run(main())`: start the async program.

## 7. Run on Windows

Activate your virtual environment, then install:

``` powershell
pip install websockets
```

Open three terminals in the project folder:

Terminal 1:

``` powershell
python chat_server.py
```

Terminal 2:

``` powershell
python chat_client.py ord_42 Ravi
```

Terminal 3:

``` powershell
python chat_client.py ord_42 Asha
```

Try sending messages in both directions, then type `/quit` in one client
and observe the leave notification in the other.

  -----------------------------------------------------------------------
  Symptom                             Check
  ----------------------------------- -----------------------------------
  `ModuleNotFoundError: websockets`   Install the package in the active
                                      virtual environment.

  Connection refused                  Start server first; check port
                                      8084.

  Handshake error                     Check HTTP Upgrade response and
                                      TODO 1.

  Messages not delivered              Check TODOs 2--3 and `broadcast()`.

  Sender sees own message             Expected for normal messages in
                                      this assignment.

  `NameError: time`                   Add `import time` to the server.
  -----------------------------------------------------------------------

## 8. Scaling to multiple servers

### The problem with in-memory `ROOMS`

With one server, Asha and Ravi may both be connected to that server, and
its local `ROOMS` map contains both clients.

With multiple servers behind a load balancer:

``` text
Asha <--> Server A
Ravi <--> Server B
Priya <--> Server C
```

Each server has its own in-memory `ROOMS` map. If Asha sends a message
to Server A, Server A does not have Ravi's or Priya's local socket
connections. A local broadcast cannot reach them.

### Redis Pub/Sub solution

Each server subscribes to a Redis channel for the room, such as
`room:ord_42`.

1.  Asha sends a message to Server A.
2.  Server A publishes the event to Redis channel `room:ord_42`.
3.  Servers A, B and C are subscribed to that channel.
4.  Redis delivers the event to all subscribed servers.
5.  Each server forwards the event to its own local clients in that
    room.

When Ravi replies, Server B publishes. The same flow happens in reverse.

**Every server is both publisher and subscriber:** - It publishes
messages received from its local WebSocket clients. - It subscribes to
receive messages published by other servers.

### Avoid duplicate delivery

The publishing server also receives its own Redis event because it is
subscribed. A consistent design is to publish once and have each server
forward the received Redis event to its local clients. Do not also
separately broadcast the same event locally, or clients on that server
may receive it twice.

### Redis Pub/Sub limitations

Redis Pub/Sub is live, fire-and-forget messaging: - Messages are not
stored for replay. - A subscriber disconnected from Redis can miss
messages. - It is useful for live fan-out, but not a durable message
history.

For durable events, replay or catch-up after downtime, consider Redis
Streams, Kafka or a persistent event store.

### Redis Pub/Sub vs Kafka

  -----------------------------------------------------------------------
  Redis Pub/Sub                       Kafka
  ----------------------------------- -----------------------------------
  Lightweight live messaging          Distributed event-streaming
                                      platform

  Does not retain messages for replay Retains events according to
                                      configured policies

  Offline subscribers miss messages   Consumers can resume from stored
                                      offsets while data is retained

  Useful for live fan-out             Useful for durable processing,
                                      replay and analytics
  -----------------------------------------------------------------------

Kafka is not automatically better for every chat app. Choose based on
durability, replay, throughput and operational requirements.

### Sticky sessions

Sticky sessions (session affinity) mean the load balancer tries to route
a user's connections or requests to the same backend server. For
example, Asha connects to Server A and a later reconnect is routed to
Server A.

Sticky sessions can help with server-local session state, but they do
**not** solve cross-server message delivery. If Asha is on A and Ravi is
on B, a shared broker or another cross-server communication mechanism is
still needed.

## 9. Connection capacity

There is no universal fixed number of WebSocket connections per server.
It depends on:

1.  Memory for socket state, buffers and application data.
2.  File descriptor limits: each TCP socket consumes a descriptor.
3.  Threads: thread-per-connection has memory and scheduling overhead.
4.  CPU for message processing, serialization and TLS.
5.  Network bandwidth.

This exercise uses a thread-per-connection approach. It is useful for
learning, but large systems often use asynchronous I/O to avoid one OS
thread per connection. Async I/O does not remove memory, file
descriptor, CPU or bandwidth limits.

## 10. Ping/Pong and stale connections

A phone can lose network connectivity without sending a WebSocket Close
frame. The server may not immediately know the connection is gone,
leaving a stale room member.

WebSocket Ping/Pong helps detect this:

1.  One side sends Ping.
2.  The other side responds with Pong.
3.  If Pong does not arrive within a configured timeout, the connection
    can be treated as dead.
4.  The server closes/cleans up the connection and removes the client
    from the room.
5.  Remaining users can be notified.

Either side can send Ping; many systems use server-side heartbeats.

The Python `websockets` library supports automatic heartbeats:

``` python
async with websockets.connect(
    uri,
    ping_interval=20,
    ping_timeout=20
) as websocket:
    ...
```

The values should be chosen based on application and network
requirements.

## 11. WebSocket vs POST + SSE

POST + SSE uses two separate HTTP mechanisms:

``` text
Client  -------- POST --------> Server
Client  <======= SSE ========== Server
```

The client submits a request with POST. The server streams progress or
results back using SSE.

Examples: - AI response streaming. - Background job progress. - Order
status updates. - Notifications. - Dashboard updates.

POST + SSE is a good fit when client input is request-based and the
ongoing stream is mostly server-to-client. SSE uses standard HTTP and
browser `EventSource` supports automatic reconnection.

WebSocket is a better fit when both sides need frequent, low-latency,
bidirectional communication over one persistent connection, such as
interactive chat, multiplayer games or collaborative editing.

  -----------------------------------------------------------------------
  Requirement             WebSocket               POST + SSE
  ----------------------- ----------------------- -----------------------
  Client sends data       Same WebSocket          POST request
                          connection              

  Server streams data     Same connection         SSE response

  Bidirectional on one    Yes                     No
  connection                                      

  Browser reconnect       App/library manages it  EventSource supports
                                                  automatic reconnect

  Good fit                Interactive two-way     Request-based input and
                          communication           server streaming
  -----------------------------------------------------------------------

## 12. Quick interview revision

  -----------------------------------------------------------------------
  Question                            Core answer
  ----------------------------------- -----------------------------------
  Why does WebSocket start with HTTP? HTTP Upgrade handshake and reuse of
                                      compatible web infrastructure.

  Why mask client frames?             Reduce intermediary protocol
                                      confusion; masking is not
                                      encryption.

  What breaks with multiple servers?  Each server has separate in-memory
                                      room state; messages need
                                      cross-server distribution.

  How does Redis Pub/Sub help?        Servers publish room events and
                                      subscribe to receive events from
                                      other servers.

  Does each server publish and        Yes: publish local client messages
  subscribe?                          and subscribe to other servers'
                                      events.

  What are sticky sessions?           Load-balancer affinity; not a
                                      replacement for cross-server
                                      messaging.

  What limits connection count?       Memory, file descriptors, CPU,
                                      bandwidth and threads/event-loop
                                      design.

  Why Ping/Pong?                      Detect unresponsive connections and
                                      clean up stale clients.

  When is POST + SSE better?          When client input is request-based
                                      and the server streams results or
                                      progress.
  -----------------------------------------------------------------------

## 13. Final mental model

``` text
CLIENT
  |
  | WebSocket connection
  v
WEBSOCKET SERVER
  |
  | Local room membership and message handling
  |
  | Publish/subscribe when multiple server instances exist
  v
REDIS PUB/SUB (or another message broker)
  |
  v
OTHER WEBSOCKET SERVERS
  |
  v
THEIR LOCALLY CONNECTED CLIENTS
```

Remember: 1. WebSocket keeps a persistent, bidirectional connection
between one client and one server. 2. Chat users communicate through the
server, not directly with each other. 3. The server tracks local room
members and forwards messages. 4. Threads/async tasks allow multiple
connections to be handled concurrently. 5. One server's in-memory room
map does not automatically work across multiple servers. 6. Redis
Pub/Sub distributes live room events across server instances. 7.
Heartbeats help detect connections that disappear without a clean Close
frame. 8. POST + SSE is often simpler when the client submits requests
and the server streams results.
