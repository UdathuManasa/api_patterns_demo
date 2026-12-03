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