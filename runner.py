import asyncio
import base64
import json
import os
import subprocess
import sys
from pathlib import Path

import httpx
import websockets

GATEWAY_URL = os.environ["RAILWAY_GATEWAY_URL"].rstrip("/")
RUNNER_TOKEN = os.environ["RUNNER_TOKEN"]
LOCAL_MCP_URL = os.environ.get("LOCAL_MCP_URL", "http://127.0.0.1:8029/mcp")
LOCAL_MCP_API_KEY = os.environ.get("LOCAL_MCP_API_KEY", "")


def websocket_url() -> str:
    if GATEWAY_URL.startswith("https://"):
        base = "wss://" + GATEWAY_URL[len("https://"):]
    elif GATEWAY_URL.startswith("http://"):
        base = "ws://" + GATEWAY_URL[len("http://"):]
    else:
        base = "wss://" + GATEWAY_URL
    return base + "/runner?token=" + RUNNER_TOKEN


async def forward_request(ws, message: dict) -> None:
    request_id = message["id"]
    method = message["method"]
    path = message.get("path", "/mcp")
    query = message.get("query", "")
    url = LOCAL_MCP_URL
    if query:
        separator = "&" if "?" in url else "?"
        url += separator + query

    headers = dict(message.get("headers", {}))
    headers.pop("host", None)
    headers.pop("content-length", None)
    if LOCAL_MCP_API_KEY:
        headers["authorization"] = f"Bearer {LOCAL_MCP_API_KEY}"
    body = base64.b64decode(message.get("body_b64", ""))

    try:
        async with httpx.AsyncClient(timeout=None) as client:
            async with client.stream(method, url, headers=headers, content=body) as response:
                response_headers = dict(response.headers)
                first = True
                async for chunk in response.aiter_bytes():
                    payload = {
                        "type": "response" if first else "chunk",
                        "id": request_id,
                        "status": response.status_code if first else None,
                        "headers": response_headers if first else None,
                        "body_b64": base64.b64encode(chunk).decode("ascii"),
                        "done": False,
                    }
                    await ws.send(json.dumps({k: v for k, v in payload.items() if v is not None}))
                    first = False
                if first:
                    await ws.send(json.dumps({
                        "type": "response",
                        "id": request_id,
                        "status": response.status_code,
                        "headers": response_headers,
                        "body_b64": "",
                        "done": True,
                    }))
                else:
                    await ws.send(json.dumps({"type": "done", "id": request_id}))
    except Exception as exc:
        await ws.send(json.dumps({"type": "error", "id": request_id, "error": str(exc)}))


async def main() -> None:
    async with websockets.connect(websocket_url(), max_size=None, ping_interval=20) as ws:
        print("Connected to Railway gateway", flush=True)
        async for raw in ws:
            message = json.loads(raw)
            if message.get("type") == "http_request":
                await forward_request(ws, message)


if __name__ == "__main__":
    asyncio.run(main())
