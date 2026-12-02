## How EventSource and StreamingResponse Work Internally

### 1. Browser initiates the connection

```javascript
const es = new EventSource("/orders/123/events");
```

- Browser sends one HTTP GET request with `Accept: text/event-stream`.
- The server returns an HTTP response with `Content-Type: text/event-stream`.
- The HTTP response remains open while events are being streamed.

### 2. What does StreamingResponse do?

```python
return StreamingResponse(
    event_generator(),
    media_type="text/event-stream"
)
```

- FastAPI returns a `StreamingResponse` object.
- StreamingResponse is processed on the **server side** by Starlette.
- It consumes the Python generator and sends each yielded chunk as part of the HTTP response body.
- Uvicorn handles the ASGI communication and network transmission.

**Important:** StreamingResponse is NOT a scheduled job. It does not periodically check for events.

### 3. What does the generator do?

```python
def event_generator():
    while True:
        wait_for_new_event()

        yield write_event(...)
```

- Generator waits for a new event using `condition.wait_for()`.
- Kitchen updates the order and calls `notify_all()`.
- Generator wakes up and produces an SSE message using `yield`.
- `yield` pauses the generator.
- StreamingResponse consumes that chunk and sends it.
- When StreamingResponse requests the next chunk, the generator resumes and waits for another event.

### 4. What does yield mean?

Think of it as:

**"Here is the next piece of response data. Pause me until the consumer requests the next piece."**

StreamingResponse is the consumer; the browser does not directly call `next()` on the generator.

### 5. How does the browser receive events?

Python creates an SSE-formatted message:

```text
id: 3
event: status
data: {"status":"PREPARING","version":3}

```

The browser's built-in EventSource parser reads the SSE fields and creates a `MessageEvent` object.

```javascript
es.addEventListener("status", (e) => {
    console.log(e.lastEventId); // "3"
    console.log(e.data);        // JSON string

    const order = JSON.parse(e.data);
});
```

| SSE field | Browser property |
|---|---|
| `id` | `e.lastEventId` |
| `event` | Selects the event listener |
| `data` | `e.data` |

### 6. What happens when the connection breaks?

- Browser remembers the last successfully received event ID.
- EventSource automatically reconnects using another HTTP GET.
- It sends the `Last-Event-ID` header.
- FastAPI creates a new StreamingResponse and generator.
- Generator reads event history and replays events after the last received ID.

**This is why we maintain event history on the server.**

### 7. Complete architecture

```text
CLIENT — Browser
    |
    | EventSource creates HTTP GET
    v
SERVER — FastAPI
    |
    | Returns StreamingResponse
    v
StreamingResponse (server-side)
    |
    | Consumes generator
    v
Event Generator
    |
    | Waits for new event
    | yield SSE message
    v
StreamingResponse
    |
    | Sends response body bytes
    v
Uvicorn / HTTP / TCP
    |
    v
CLIENT — Browser
    |
    | EventSource parses SSE
    | Creates MessageEvent
    v
JavaScript event listener
    |
    v
Update UI

```

### Key takeaways

- **EventSource:** Browser API that establishes and maintains the SSE connection.
- **StreamingResponse:** Server-side response handler that streams generated data.
- **Generator:** Produces response chunks using `yield`.
- **Condition:** Waits for notifications when new events arrive.
- **Uvicorn:** Handles ASGI communication and network transmission.
- **EventSource parser:** Converts incoming SSE text into browser `MessageEvent` objects.
- **Last-Event-ID:** Enables reconnection and replay of missed events.

**Remember:** One HTTP GET → One long-lived HTTP response → Multiple SSE events → One browser EventSource listener handling those events.