"""
Exercise 04 — terminal WebSocket chat client.

Install:
    pip install websockets

Run in two terminals:
    python chat_client.py ord_42 Ravi
    python chat_client.py ord_42 Asha

Type a line + Enter to send it. Type /quit to leave.
"""

import argparse
import asyncio
import json
from urllib.parse import quote

import websockets


async def receive_messages(websocket):
    """
    Receive messages pushed by the server continuously.

    Hint:
        `async for message in websocket:` iterates until the connection closes.
        Parse JSON with json.loads(message).
    """
    #Implement the receive loop.
    try:
        async for message in websocket:
            data = json.loads(message)

            if data.get("type") == "message":
                print(f"\n{data.get('from')}: {data.get('text')}")

            elif data.get("type") == "typing":
                print(f"\n{data.get('from')} is typing...")

            else:
                print(f"\n{data}")
    except websockets.ConnectionClosed:
        print("\nDisconnected from server.")


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("order", nargs="?", default="ord_42")
    parser.add_argument("user", nargs="?", default=None)
    args = parser.parse_args()

    user = args.user or f"terminal-{int(__import__('random').random() * 100)}"
    uri = (
        "ws://localhost:8084/chat"
        f"?order={quote(args.order)}&user={quote(user)}"
    )

    # Connect and chat.
    #
    # 1. Open the WebSocket connection:
    #       async with websockets.connect(uri) as websocket:
    #
    # 2. Start receive_messages(websocket) concurrently.
    #       Hint: asyncio.create_task(...)
    #
    # 3. Read terminal input without blocking the event loop:
    #       line = await asyncio.to_thread(input, "")
    #
    # 4. For "/quit":
    #       await websocket.close()
    #       stop the receive task
    #
    # 5. Otherwise create a JSON message:
    #       payload = {"type": "message", "text": line}
    #       message = json.dumps(payload)
    #       await websocket.send(message)
    #
    # Important:
    #   Receiving and reading terminal input must happen concurrently.
    #   Do not wait for a server response before sending the next message.

    async with websockets.connect(uri) as websocket:
        print(f"Connected as {args.user} to room {args.order}")
        print("Type a message. Use /quit to exit.")

        # Start receiving in the background
        receiver = asyncio.create_task(receive_messages(websocket))

        try:
            while True:
                line = await asyncio.to_thread(input, "")

                if line.strip() == "/quit":
                    await websocket.close()
                    break

                message = {
                    "type": "message",
                    "text": line
                }

                await websocket.send(json.dumps(message))

        except (EOFError, KeyboardInterrupt):
            await websocket.close()

        finally:
            if not receiver.done():
                receiver.cancel()


if __name__ == "__main__":
    asyncio.run(main())
