"""
Exercise 04 — WebSockets, from scratch (plain sockets, no framework).

Run:
    python chat_server.py

Then open http://localhost:8084 in two browser tabs.

WebSocket URL:
    ws://localhost:8084/chat?order=ord_42&user=Ravi

Client -> server:
    {"type":"message","text":"I'm at the gate"}
    {"type":"typing"}

Server -> client:
    {"type":"message","from":"Ravi","text":"...","at":1730000000000}
    {"type":"typing","from":"Ravi"}
    {"type":"system","text":"Ravi joined","online":["Ravi","Asha"]}

The point: WebSocket starts as HTTP Upgrade. After the 101 response,
the same TCP connection carries WebSocket frames in both directions.

"""

import base64
import hashlib
import json
import socket
import threading
import time
from urllib.parse import parse_qs, urlsplit

HOST = "127.0.0.1"
PORT = 8084
WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# room/order id -> set of connected Client objects
ROOMS = {}
ROOMS_LOCK = threading.Lock()


class Client:
    """One connected browser/app. Lock writes because multiple threads can broadcast."""

    def __init__(self, user, room, sock):
        self.user = user
        self.room = room
        self.sock = sock
        self.send_lock = threading.Lock()

    def send(self, text):
        payload = text.encode("utf-8")
        with self.send_lock:

            write_frame(self.sock, TEXT, payload)

    def send_raw(self, opcode, payload):
        with self.send_lock:
            write_frame(self.sock, opcode, payload)

    def __repr__(self):
        return f"{self.user}@{self.room}"


# =====================================================================
'''

Operation	            Result type
text	                     str
text.encode()	            bytes
hashlib.sha1(...).digest()	bytes
base64.b64encode(h)	        bytes
.decode("utf-8")	        str

Why decode at the end? Because the HTTP response 
header expects a string value, while Base64 encoding returns bytes.

Important: Base64 encoding and UTF-8 encoding are different things.
- UTF-8 .encode() converts text into bytes.
- Base64 b64encode() converts arbitrary bytes into Base64-represented bytes.

text is a Python string (str).
    text_bytes = text.encode("utf-8")
Converts string → bytes using () because hashlib.sha1() works with bytes.
SHA-1 returns raw hash bytes, not a normal string.
Base64 encoding also returns bytes. We decode those bytes into a normal Python string.

eg: return base64.b64encode(h) # b'S3pPLMBiTxaQ9kYGzzhZRbK+xOo='
but return base64.b64encode(h).decode("utf-8") # 'S3pPLMBiTxaQ9kYGzzhZRbK+xOo='


Method	        Conversion
.encode()	    String → Bytes
.decode()	    Bytes → String
.digest()	    Hash → Raw bytes
.hexdigest()	Hash → Hexadecimal string

'''
# =====================================================================

def accept_key(sec_websocket_key):
    """
    Complete the WebSocket handshake key calculation.

    Return:
        Base64(SHA-1(sec_websocket_key + WEBSOCKET_GUID))

    Hint:
        hashlib.sha1(...)
        base64.b64encode(...)
        .hexdigest() is NOT what the handshake needs; think about digest bytes.
    """
    text = sec_websocket_key + WEBSOCKET_GUID
    text_bytes = text.encode("utf-8")
    h = hashlib.sha1(text_bytes).digest()
    
    return base64.b64encode(h).decode("utf-8")


def on_open(client):
    """
      - Add client to ROOMS (create the room set if needed).
      - Tell EVERYONE in the room, including the newcomer:
          {"type":"system","text":"<user> joined","online":[...names...]}
      - Use broadcast() below.
    """
    with ROOMS_LOCK:
        # Get existing users before adding the new client
        room_clients = ROOMS.setdefault(client.room, set())

        online_users = [c.user for c in room_clients]

        # Add the newly connected client
        room_clients.add(client)

    # Prepare notification
    message = {
        "type": "system",
        "text": f"{client.user} joined",
        "online": online_users
    }

    # Notify everyone except the newly joined client
    broadcast(
        room=client.room,
        message=message,
        except_client=client
    )


def on_message(client, text):
    """
    Parse text with json.loads() (you get a dict).

      - {"type":"message","text":"..."}:
          blank text -> ignore
          otherwise broadcast to EVERYONE in the room:
          {"type":"message","from":client.user,"text":...,"at":current_time_ms}

      - {"type":"typing"}:
          broadcast {"type":"typing","from":client.user}
          to everyone EXCEPT this client.

      - Anything else:
          client.send({"type":"error","text":"unknown message type"})
    """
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

        # Ignore blank messages
        if not message_text:
            return

        message = {
            "type": "message",
            "from": client.user,
            "text": message_text,
            "at": int(time.time() * 1000)
        }

        # Broadcast to everyone, including sender
        broadcast(
            room=client.room,
            message=message
        )

    elif message_type == "typing":
        message = {
            "type": "typing",
            "from": client.user
        }

        # Exclude sender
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

def on_close(client):
    """
      - Remove client from its room.
      - Drop the room when it becomes empty.
      - Tell the remaining clients that this user left.
    """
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

    broadcast(
        room=client.room,
        message=message
    )


# =====================================================================
# GIVEN — helpers
# =====================================================================

TEXT = 0x1
BINARY = 0x2
CLOSE = 0x8
PING = 0x9
PONG = 0xA
CONTINUATION = 0x0


def broadcast(room, message, except_client=None):
    """Send a JSON message to everyone in a room except except_client."""
    payload = json.dumps(message, separators=(",", ":"))
    with ROOMS_LOCK:
        recipients = list(ROOMS.get(room, set()))

    for other in recipients:
        if other is except_client:
            continue
        try:
            other.send(payload)
        except OSError as exc:
            print(f"   could not reach {other} ({exc})")


def system_message(room, text):
    with ROOMS_LOCK:
        online = sorted(client.user for client in ROOMS.get(room, set()))
    return {"type": "system", "text": text, "online": online}


def read_http_request(reader):
    """Read the HTTP request line and headers from a buffered socket reader."""
    request_line = reader.readline()
    if not request_line:
        return None

    request_line = request_line.decode("iso-8859-1").strip()
    parts = request_line.split()
    if len(parts) < 2:
        return None

    target = parts[1]
    headers = {}
    while True:
        line = reader.readline()
        if not line or line in (b"\r\n", b"\n"):
            break
        decoded = line.decode("iso-8859-1").strip()
        if ":" in decoded:
            name, value = decoded.split(":", 1)
            headers[name.strip().lower()] = value.strip()

    parsed = urlsplit(target)
    query_values = parse_qs(parsed.query, keep_blank_values=True)
    query = {key: values[0] for key, values in query_values.items()}
    return {
        "method": parts[0],
        "path": parsed.path,
        "query": query,
        "headers": headers,
    }


def respond_http(sock, status, content_type, body):
    body_bytes = body.encode("utf-8")
    reasons = {
        200: "OK",
        400: "Bad Request",
        404: "Not Found",
        501: "Not Implemented",
    }
    response = (
        f"HTTP/1.1 {status} {reasons.get(status, 'Error')}\r\n"
        f"Content-Type: {content_type}\r\n"
        f"Content-Length: {len(body_bytes)}\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("ascii") + body_bytes
    sock.sendall(response)


def read_exact(reader, count):
    chunks = []
    remaining = count
    while remaining:
        chunk = reader.read(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def read_frame(reader):
    """
    Read one complete WebSocket message.
    Browser/client -> server frames are masked.
    Handles fragmented data messages and control frames.
    """
    message = bytearray()
    message_opcode = None

    while True:
        first = read_exact(reader, 2)
        if first is None:
            return None

        b0, b1 = first
        fin = (b0 & 0x80) != 0
        opcode = b0 & 0x0F
        masked = (b1 & 0x80) != 0
        length = b1 & 0x7F

        if length == 126:
            extended = read_exact(reader, 2)
            if extended is None:
                return None
            length = int.from_bytes(extended, "big")
        elif length == 127:
            extended = read_exact(reader, 8)
            if extended is None:
                return None
            length = int.from_bytes(extended, "big")

        if length > 1_000_000:
            raise OSError("frame too large")

        mask = read_exact(reader, 4) if masked else None
        payload = read_exact(reader, length)
        if payload is None:
            return None

        if masked:
            payload = bytes(byte ^ mask[i % 4] for i, byte in enumerate(payload))

        # Control frames are never fragmented.
        if opcode >= 0x8:
            return opcode, payload

        if message_opcode is None:
            message_opcode = opcode
        message.extend(payload)

        if fin:
            return message_opcode, bytes(message)


def write_frame(sock, opcode, payload):
    """Server -> client frames are not masked."""
    length = len(payload)
    frame = bytearray([0x80 | opcode])

    if length < 126:
        frame.append(length)
    elif length < 65536:
        frame.append(126)
        frame.extend(length.to_bytes(2, "big"))
    else:
        frame.append(127)
        frame.extend(length.to_bytes(8, "big"))

    frame.extend(payload)
    sock.sendall(frame)


def handle_connection(sock, address):
    client = None
    reader = sock.makefile("rb")

    try:
        request = read_http_request(reader)
        if request is None:
            return

        if request["path"] == "/":
            respond_http(sock, 200, "text/html; charset=utf-8", CHAT_PAGE)
            return

        if request["path"] != "/chat":
            respond_http(sock, 404, "text/plain", "Not found")
            return

        # 1. Upgrade request: still ordinary HTTP.
        headers = request["headers"]
        if headers.get("upgrade", "").lower() != "websocket":
            respond_http(sock, 400, "text/plain",
                         "This endpoint only speaks WebSocket (send Upgrade: websocket)")
            return

        user = request["query"].get("user")
        room = request["query"].get("order")
        if not user or not user.strip() or not room or not room.strip():
            respond_http(sock, 400, "text/plain", "Need ?order=...&user=...")
            return

        try:
            accept = accept_key(headers.get("sec-websocket-key", ""))
        except NotImplementedError as exc:
            respond_http(sock, 501, "text/plain", str(exc))
            return

        # 2. Switch protocols. After this, bytes are WebSocket frames, not HTTP.
        response = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n"
            "\r\n"
        )
        sock.sendall(response.encode("ascii"))

        client = Client(user.strip(), room.strip(), sock)
        print(f"+ {client} connected")

        try:
            on_open(client)
        except NotImplementedError as exc:
            client.send(json.dumps({"type": "error", "text": str(exc)}))

        # 3. Read WebSocket frames until connection closes.
        while True:
            frame = read_frame(reader)
            if frame is None:
                break

            opcode, payload = frame

            if opcode == TEXT:
                try:
                    on_message(client, payload.decode("utf-8"))
                except NotImplementedError as exc:
                    client.send(json.dumps({"type": "error", "text": str(exc)}))
            elif opcode == PING:
                client.send_raw(PONG, payload)
            elif opcode == CLOSE:
                client.send_raw(CLOSE, payload)
                break
            else:
                # Binary and pong frames are ignored in this chat exercise.
                pass

    except (OSError, ConnectionError):
        # Client vanished — normal for a network application.
        pass
    finally:
        if client is not None:
            print(f"- {client} disconnected")
            try:
                on_close(client)
            except NotImplementedError:
                pass
        try:
            reader.close()
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass


def serve_forever():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, PORT))
        server.listen()
        print(f"Chat server on http://localhost:{PORT} (open it in two tabs)")

        while True:
            client_sock, address = server.accept()
            client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(
                target=handle_connection,
                args=(client_sock, address),
                daemon=True,
            ).start()


CHAT_PAGE = r"""<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuickBite Rider Chat</title>
<style>
body{font-family:system-ui,sans-serif;background:#12002b;color:#fff;max-width:560px;margin:24px auto;padding:0 16px}
h1{background:linear-gradient(90deg,#00e5ff,#d500f9);-webkit-background-clip:text;color:transparent;margin-bottom:8px}
input,button{font:inherit;border-radius:10px;border:0;padding:10px 12px}
input{background:#2a1050;color:#fff}button{background:#ff3d00;color:#fff;font-weight:700;cursor:pointer}
#join input{width:120px}#log{height:340px;overflow:auto;background:#1c0840;border-radius:14px;padding:12px;margin:12px 0}
.msg{margin:6px 0;padding:8px 12px;border-radius:14px;max-width:80%;width:fit-content}
.me{background:#00c853;margin-left:auto}.them{background:#2979ff}.sys{color:#ffea00;font-size:13px;text-align:center}
.err{color:#ff5252;font-size:13px}#typing{height:18px;font-size:13px;color:#18ffff}
#state{display:inline-block;padding:3px 10px;border-radius:999px;background:#555;font-size:12px}
.on{background:#00e676!important;color:#002}
</style>
</head>
<body>
<h1>Rider ⇄ Customer chat</h1>
<div id="join">
<input id="order" value="ord_42" placeholder="order id">
<input id="user" placeholder="your name">
<button id="go">Join</button> <span id="state">offline</span>
</div>
<div id="log"></div><div id="typing"></div>
<form id="send"><input id="text" style="width:75%" placeholder="Type a message" autocomplete="off"> <button>Send</button></form>
<script>
let ws, me, typingTimer;
const $ = id => document.getElementById(id);
$('user').value = ['Ravi (rider)', 'Asha (customer)'][Math.floor(Math.random() * 2)];
function add(cls, text) {
  const d = document.createElement('div');
  d.className = cls;
  d.textContent = text;
  $('log').appendChild(d);
  $('log').scrollTop = 1e9;
}
$('go').onclick = () => {
  me = $('user').value.trim();
  ws = new WebSocket(`ws://${location.host}/chat?order=${encodeURIComponent($('order').value)}&user=${encodeURIComponent(me)}`);
  ws.onopen = () => { $('state').textContent = 'connected'; $('state').className = 'on'; };
  ws.onclose = () => { $('state').textContent = 'offline'; $('state').className = ''; };
  ws.onmessage = e => {
    const m = JSON.parse(e.data);
    if (m.type === 'message') {
      $('typing').textContent = '';
      add('msg ' + (m.from === me ? 'me' : 'them'), (m.from === me ? '' : m.from + ': ') + m.text);
    } else if (m.type === 'system') {
      add('sys', `${m.text} · online: ${m.online.join(', ')}`);
    } else if (m.type === 'typing') {
      $('typing').textContent = `${m.from} is typing...`;
      clearTimeout(typingTimer);
      typingTimer = setTimeout(() => $('typing').textContent = '', 1500);
    } else if (m.type === 'error') {
      add('err', m.text);
    }
  };
};
$('text').oninput = () => ws && ws.readyState === 1 && ws.send(JSON.stringify({type:'typing'}));
$('send').onsubmit = e => {
  e.preventDefault();
  if (ws && ws.readyState === 1) ws.send(JSON.stringify({type:'message', text:$('text').value}));
  $('text').value = '';
};
</script>
</body>
</html>
"""


if __name__ == "__main__":
    serve_forever()
