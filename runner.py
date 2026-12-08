import asyncio
import base64
import json
import os

import httpx
import websockets


GATEWAY_URL = os.environ["RAILWAY_GATEWAY_URL"].rstrip("/")
RUNNER_TOKEN = os.environ["RUNNER_TOKEN"]

LOCAL_MCP_URL = os.environ.get(
    "LOCAL_MCP_URL",
    "http://127.0.0.1:8029/mcp",
)

LOCAL_MCP_API_KEY = os.environ["LOCAL_MCP_API_KEY"]


def websocket_url() -> str:
    if GATEWAY_URL.startswith("https://"):
        base_url = "wss://" + GATEWAY_URL[len("https://"):]
    elif GATEWAY_URL.startswith("http://"):
        base_url = "ws://" + GATEWAY_URL[len("http://"):]
    else:
        base_url = "wss://" + GATEWAY_URL

    return f"{base_url}/runner?token={RUNNER_TOKEN}"


async def forward_request(
    websocket,
    message: dict,
) -> None:
    request_id = message["id"]
    method = message["method"]
    query = message.get("query", "")

    local_url = LOCAL_MCP_URL

    if query:
        separator = "&" if "?" in local_url else "?"
        local_url = f"{local_url}{separator}{query}"

    headers = dict(message.get("headers", {}))

    headers.pop("host", None)
    headers.pop("content-length", None)
    headers.pop("origin", None)

    # Dust's Authorization header must not be sent to the local server.
    # The local ChemDraw MCP server uses its own local API key.
    headers["authorization"] = (
        f"Bearer {LOCAL_MCP_API_KEY}"
    )

    body = base64.b64decode(
        message.get("body_b64", "")
    )

    try:
        async with httpx.AsyncClient(
            timeout=None
        ) as client:
            async with client.stream(
                method,
                local_url,
                headers=headers,
                content=body,
            ) as response:
                response_headers = dict(response.headers)

                # Send the HTTP status and headers immediately.
                # This prevents Dust from timing out while waiting
                # for the first response chunk.
                await websocket.send(
                    json.dumps(
                        {
                            "type": "response",
                            "id": request_id,
                            "status": response.status_code,
                            "headers": response_headers,
                            "body_b64": "",
                            "done": False,
                        }
                    )
                )

                async for chunk in response.aiter_bytes():
                    if not chunk:
                        continue

                    await websocket.send(
                        json.dumps(
                            {
                                "type": "chunk",
                                "id": request_id,
                                "body_b64": base64.b64encode(
                                    chunk
                                ).decode("ascii"),
                            }
                        )
                    )

                await websocket.send(
                    json.dumps(
                        {
                            "type": "done",
                            "id": request_id,
                        }
                    )
                )

    except Exception as exc:
        await websocket.send(
            json.dumps(
                {
                    "type": "error",
                    "id": request_id,
                    "error": str(exc),
                }
            )
        )


async def run_connection() -> None:
    async with websockets.connect(
        websocket_url(),
        max_size=None,
        ping_interval=20,
    ) as websocket:
        print(
            "Connected to Railway gateway",
            flush=True,
        )

        async for raw_message in websocket:
            message = json.loads(raw_message)

            if message.get("type") == "http_request":
                await forward_request(
                    websocket,
                    message,
                )


async def main() -> None:
    while True:
        try:
            await run_connection()

        except Exception as exc:
            print(
                f"Connection closed: {exc}",
                flush=True,
            )
            print(
                "Retrying in 5 seconds...",
                flush=True,
            )

            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
