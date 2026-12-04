Let's go through both files line by line as if we are building them together from scratch. Do not worry about memorizing everything at once—focus on **what each line does** and **why it is there**.

---

### Part 1: `server.py` — The Central Hub

The server's job is to open a "door" (port `9999`), welcome clients, listen to what each client says, and forward that message to everyone else.

#### Setup and Shared State

* `import socket` and `import threading` — Bring in Python's `socket` module for network connections and `threading` so the server can handle multiple clients at the same time instead of freezing on one client.
* `clients = {}` — A dictionary mapping each connected client socket (`conn`) to that user's display name (`"Alice"`, `"Bob"`, etc.).
* `clients_lock = threading.Lock()` — A safety lock. Because multiple client threads read and modify `clients` at the same time, acquiring `clients_lock` ensures two threads do not alter the dictionary simultaneously and corrupt it.

#### The `broadcast()` Function

```python
def broadcast(message: str, sender_conn=None):

```

Defines a function that sends `message` to connected clients, optionally skipping `sender_conn` (the person who sent it).

* `data = (message + "\n").encode("utf-8")` — Adds a newline (`\n`) at the end as a message boundary, then converts the text string into raw bytes using UTF-8 so it can travel over a socket.
* `with clients_lock:` — Locks access to `clients` for the block below and automatically releases the lock when done.
* `targets = [conn for conn in clients if conn is not sender_conn]` — Builds a list of recipient sockets, excluding the sender if `sender_conn` was passed.
* `dead = []` — Tracks any client sockets that fail when we try to send to them (for example, if a user closed their window abruptly).
* `for conn in targets:` — Loops through each recipient socket.
* `try: conn.sendall(data)` — Attempts to send **all** bytes of `data` (unlike `send()`, which may only send part of the data in one call).
* `except OSError: dead.append(conn)` — If sending fails due to a socket/network error, record `conn` in `dead` instead of crashing the server.


* `for conn in dead:` — Cleans up any broken connections we just found:
* `clients.pop(conn, None)` — Removes the dead socket from `clients` safely.
* `conn.close()` inside a `try/except OSError` — Releases operating-system socket resources cleanly.



#### The `handle_client()` Function (Runs Once Per Client)

```python
def handle_client(conn: socket.socket, addr):

```

Runs inside its own thread for a single connected client, receiving `conn` (the dedicated socket for this client) and `addr` (the client's `(ip, port)` tuple).

* `name = str(addr)` — Sets a fallback name in case the client sends an empty name.
* `try:` — Wraps the client's session so network drops are handled gracefully.
* `raw_name = conn.recv(1024).decode("utf-8").strip()` — Reads up to 1024 bytes sent right after connecting (the user's name), decodes bytes to `str`, and strips leading/trailing whitespace.
* `if raw_name: name = raw_name` — Uses the entered name if it is non-empty.
* `with clients_lock: clients[conn] = name` — Registers this client in the active `clients` dictionary.
* `print(f"Connected with {addr} as {name}")` — Logs the join event in the server terminal.
* `conn.sendall(b"Connected to chat. Type /quit to exit.\n")` — Sends a welcome byte string (`b"..."`) back to this specific client.
* `broadcast(f"[Server] {name} joined the chat.", sender_conn=conn)` — Announces the arrival to everyone *else* in the chat.



Now comes the **receive loop** for this client:

* `buffer = ""` — Holds leftover partial text. Because TCP is a continuous byte stream, one `recv()` might contain half a message or two messages glued together.
* `while True:` — Keeps listening to this client until they disconnect or type `/quit`.
* `chunk = conn.recv(1024)` — Waits for up to 1024 bytes from this client.
* `if not chunk: break` — An empty `b""` return from `recv()` means the client closed their end of the connection, so exit the loop.
* `buffer += chunk.decode("utf-8", errors="replace")` — Appends decoded text to `buffer`; `errors="replace"` prevents a crash if an incomplete multi-byte character arrives at a chunk boundary.
* `while "\n" in buffer:` — Extracts every complete line ending with `\n`:
* `line, buffer = buffer.split("\n", 1)` — Splits off the first complete line and keeps the remainder in `buffer`.
* `msg = line.strip()` — Removes `\r` or extra spaces around the message.
* `if not msg: continue` — Ignores blank lines.
* `if msg == "/quit": return` — Exits `handle_client()` cleanly when the user types `/quit`.
* `broadcast(f"{name}: {msg}", sender_conn=conn)` — Forwards the formatted chat line to all other connected clients.





Now comes **cleanup** when `handle_client()` exits for any reason:

* `except OSError: pass` — Ignores socket errors during disconnect.
* `finally:` — Always runs before the thread finishes:
* Removes `conn` from `clients` under `clients_lock` and records whether it was still present (`existed`).
* Closes `conn` safely.
* If `existed` is true, prints a disconnect log and broadcasts `[Server] <name> left the chat.` to remaining clients.



#### The `main()` Function (Starting and Accepting Connections)

* `s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)` — Creates the main listening socket using `AF_INET` (IPv4) and `SOCK_STREAM` (TCP).
* `s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)` — Allows reusing port `9999` quickly after restarting the server instead of hitting an "address already in use" wait state.
* `s.bind(("localhost", 9999))` — Attaches the server socket to `localhost` (`127.0.0.1`) on port `9999`.
* `s.listen(10)` — Marks `s` as a listening socket that can queue up to 10 pending incoming connections before accepting them.
* `print("Chat server listening on localhost:9999...")` — Confirms the server is ready.
* `try: while True:` — Loops forever accepting new clients:
* `conn, addr = s.accept()` — Blocks until a client connects, then returns a new socket `conn` for talking to that client and their `addr`.
* `t = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)` — Creates a background daemon thread for that client (`daemon=True` lets Python exit even if a background thread is still lingering).
* `t.start()` — Starts the thread immediately so `s.accept()` can wait for the next client.


* `except KeyboardInterrupt:` — Catches `Ctrl+C` in the server terminal so shutdown is controlled rather than a raw traceback.
* `finally:` — Closes all active client sockets and closes the main listening socket `s`.
* `if __name__ == "__main__": main()` — Runs `main()` only when `server.py` is executed directly as a script.

---

### Part 2: `client.py` — Connecting, Sending, and Receiving

Each client needs **two** concurrent jobs: listening for incoming messages from the server without blocking typing, and reading user input from the keyboard to send to the server.

#### The `receive_loop()` Function (Background Thread)

```python
def receive_loop(sock: socket.socket):

```

Runs in a background thread to continuously read messages sent by the server over `sock`.

* `buffer = ""` — Accumulates incoming bytes as strings until full `\n`-terminated lines are available.
* `try: while True:` — Loops while connected:
* `chunk = sock.recv(1024)` — Waits for up to 1024 bytes from the server.
* `if not chunk:` — Server closed the connection: prints `\n[Disconnected from server]` and breaks out of the loop.
* `buffer += chunk.decode("utf-8", errors="replace")` — Appends decoded text safely.
* `while "\n" in buffer:` — Splits out each complete message line:
* `line, buffer = buffer.split("\n", 1)`
* `print(f"\r{line}\n> ", end="", flush=True)` — `\r` moves the cursor to the start of the current input line so incoming chat text does not mash into your `> ` prompt, prints `line`, redraws `> `, and `flush=True` forces immediate display.




* `except OSError: pass` — Stops quietly when the socket is closed during exit.

#### The `main()` Function (Connect + Send Loop)

* `c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)` — Creates a TCP IPv4 socket for the client.
* `name = input("Enter your name: ").strip() or "Anonymous"` — Prompts for a name, strips whitespace, and defaults to `"Anonymous"` if left blank.
* `c.connect(("localhost", 9999))` — Connects to the server **before** sending anything (fixing the `WinError 10057` issue from earlier).
* `c.sendall(name.encode("utf-8"))` — Sends the user's name as the first message so the server knows who joined.
* `t = threading.Thread(target=receive_loop, args=(c,), daemon=True)` and `t.start()` — Starts the background receiver thread immediately.
* `try: while True:` — Main thread send loop:
* `msg = input("> ")` — Waits for the user to type a line and press Enter.
* `if not msg: continue` — Skips empty input.
* `c.sendall((msg + "\n").encode("utf-8"))` — Appends `\n` so the server can split messages cleanly, encodes to UTF-8, and sends all bytes.
* `if msg.strip() == "/quit": break` — Breaks out of the send loop if the user types `/quit`.


* `except (KeyboardInterrupt, EOFError):` — Handles `Ctrl+C` or `Ctrl+Z`/`Ctrl+D` gracefully:
* Tries sending `/quit\n` to notify the server before exiting.


* `finally:` — Cleans up the client socket:
* `c.shutdown(socket.SHUT_RDWR)` (inside `try/except OSError`) — Signals that this side is done sending and receiving.
* `c.close()` — Closes the socket descriptor.


* `if __name__ == "__main__": main()` — Runs `main()` when `client.py` is executed directly.


