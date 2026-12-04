import socket
import threading

clients = {}  # conn -> name
clients_lock = threading.Lock()


def broadcast(message: str, sender_conn=None):
    data = (message + "\n").encode("utf-8")
    with clients_lock:
        targets = [conn for conn in clients if conn is not sender_conn]
        dead = []
        for conn in targets:
            try:
                conn.sendall(data)
            except OSError:
                dead.append(conn)
        for conn in dead:
            clients.pop(conn, None)
            try:
                conn.close()
            except OSError:
                pass


def handle_client(conn: socket.socket, addr):
    name = str(addr)
    try:
        raw_name = conn.recv(1024).decode("utf-8").strip()
        if raw_name:
            name = raw_name

        with clients_lock:
            clients[conn] = name

        print(f"Connected with {addr} as {name}")
        conn.sendall(b"Connected to chat. Type /quit to exit.\n")
        broadcast(f"[Server] {name} joined the chat.", sender_conn=conn)

        buffer = ""
        while True:
            chunk = conn.recv(1024)
            if not chunk:
                break
            buffer += chunk.decode("utf-8", errors="replace")
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                msg = line.strip()
                if not msg:
                    continue
                if msg == "/quit":
                    return
                broadcast(f"{name}: {msg}", sender_conn=conn)
    except OSError:
        pass
    finally:
        with clients_lock:
            existed = clients.pop(conn, None) is not None
        try:
            conn.close()
        except OSError:
            pass
        if existed:
            print(f"Disconnected: {name} {addr}")
            broadcast(f"[Server] {name} left the chat.")


def main():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("localhost", 9999))
    s.listen(10)
    print("Chat server listening on localhost:9999...")

    try:
        while True:
            conn, addr = s.accept()
            t = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
            t.start()
    except KeyboardInterrupt:
        print("\nShutting down server...")
    finally:
        with clients_lock:
            for conn in list(clients):
                try:
                    conn.close()
                except OSError:
                    pass
            clients.clear()
        s.close()


if __name__ == "__main__":
    main()