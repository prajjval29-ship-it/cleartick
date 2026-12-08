import asyncio
import json

from websockets.exceptions import InvalidURI, WebSocketException


INITIAL_BACKOFF_SECONDS = 2
MAX_BACKOFF_SECONDS = 30
RECOVERABLE_ERRORS = (WebSocketException, OSError, TimeoutError)


async def run_websocket_with_backoff(
    exchange_name: str,
    ws_url: str,
    subscribe_message: dict,
    handle_message,
    producer,
    connect_fn,
    sleep_fn=asyncio.sleep,
):
    """Run an exchange WebSocket loop with exponential backoff (2s..30s) on disconnect.

    Backoff resets to INITIAL_BACKOFF_SECONDS once a connection receives its first
    message after subscribing. Cancellation and fatal configuration/programming
    errors (including InvalidURI) propagate immediately without retrying.
    """
    backoff = INITIAL_BACKOFF_SECONDS
    has_connected_once = False

    while True:
        try:
            async with connect_fn(ws_url) as websocket:
                if has_connected_once:
                    print(f"Reconnected to {exchange_name}")
                else:
                    print(f"Connected to {exchange_name}")
                    has_connected_once = True

                await websocket.send(json.dumps(subscribe_message))

                while True:
                    raw_message = await websocket.recv()
                    # Reset backoff after the connection delivers at least one frame.
                    backoff = INITIAL_BACKOFF_SECONDS

                    try:
                        message = json.loads(raw_message)
                    except (json.JSONDecodeError, UnicodeDecodeError, TypeError) as exc:
                        print(f"{exchange_name} malformed JSON routed to DLQ: {exc}")
                        await producer.send_dlq(
                            exchange_name.lower(),
                            type(exc).__name__,
                            str(exc),
                            raw_message,
                        )
                        continue

                    if not isinstance(message, dict):
                        print(
                            f"{exchange_name} non-object payload routed to DLQ: "
                            f"{type(message).__name__}"
                        )
                        await producer.send_dlq(
                            exchange_name.lower(),
                            "ValueError",
                            f"Expected JSON object payload, got {type(message).__name__}",
                            raw_message,
                        )
                        continue

                    await handle_message(message, producer)

        except asyncio.CancelledError:
            raise
        except InvalidURI:
            raise
        except RECOVERABLE_ERRORS as exc:
            print(
                f"{exchange_name} WebSocket disconnected ({exc}); "
                f"reconnecting in {backoff}s..."
            )
            await sleep_fn(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
