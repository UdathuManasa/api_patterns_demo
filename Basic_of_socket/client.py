import socket
import threading


def receive_loop(sock: socket.socket):
    buffer = ""
    try:
        while True:
            chunk = sock.recv(1024)
            if not chunk:
                print("\n[Disconnected from server]")
                break
            buffer += chunk.decode("utf-8", errors="replace")
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                print(f"\r{line}\n> ", end="", flush=True)
    except OSError:
        pass


def main():
    c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    name = input("Enter your name: ").strip() or "Anonymous"
    c.connect(("localhost", 9999))
    c.sendall(name.encode("utf-8"))

    t = threading.Thread(target=receive_loop, args=(c,), daemon=True)
    t.start()

    try:
        while True:
            msg = input("> ")
            if not msg:
                continue
            c.sendall((msg + "\n").encode("utf-8"))
            if msg.strip() == "/quit":
                break
    except (KeyboardInterrupt, EOFError):
        try:
            c.sendall(b"/quit\n")
        except OSError:
            pass
    finally:
        try:
            c.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        c.close()


if __name__ == "__main__":
    main()