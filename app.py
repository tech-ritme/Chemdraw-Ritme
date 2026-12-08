import asyncio
import base64
import json
import os
import uuid
from collections.abc import AsyncIterator
from typing import Any

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI(title="ChemDraw Dust MCP bridge", version="0.1.0")

DUST_TOKEN = os.environ.get("DUST_MCP_BEARER_TOKEN", "")
RUNNER_TOKEN = os.environ.get("RUNNER_TOKEN", "")

class RunnerHub:
    def __init__(self) -> None:
        self.websocket: WebSocket | None = None
        self.lock = asyncio.Lock()
        self.pending: dict[str, asyncio.Queue[dict[str, Any]]] = {}

    async def attach(self, websocket: WebSocket) -> None:
        async with self.lock:
            if self.websocket is not None:
                await self.websocket.close(code=1012, reason="replaced by a newer runner")
            self.websocket = websocket

    async def detach(self, websocket: WebSocket) -> None:
        async with self.lock:
            if self.websocket is websocket:
                self.websocket = None

    async def send_request(self, message: dict[str, Any]) -> asyncio.Queue[dict[str, Any]]:
        async with self.lock:
            ws = self.websocket
            if ws is None:
                raise RuntimeError("No Windows ChemDraw runner is connected")
            request_id = message["id"]
            queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
            self.pending[request_id] = queue
            try:
                await ws.send_text(json.dumps(message))
            except Exception:
                self.pending.pop(request_id, None)
                raise
            return queue

    async def publish(self, message: dict[str, Any]) -> None:
        request_id = message.get("id")
        if request_id and request_id in self.pending:
            await self.pending[request_id].put(message)

    def close_pending(self) -> None:
        for queue in self.pending.values():
            queue.put_nowait({"type": "error", "error": "runner disconnected"})

    def finish(self, request_id: str) -> None:
        self.pending.pop(request_id, None)

hub = RunnerHub()


def bearer_ok(value: str | None, expected: str) -> bool:
    if not expected:
        return False
    return value == f"Bearer {expected}"


def filtered_headers(headers: dict[str, str]) -> dict[str, str]:
    excluded = {"host", "content-length", "connection", "transfer-encoding"}
    return {k: v for k, v in headers.items() if k.lower() not in excluded}


@app.get("/health")
async def health() -> dict[str, Any]:
    return {"ok": True, "runner_connected": hub.websocket is not None}


@app.websocket("/runner")
async def runner_socket(websocket: WebSocket) -> None:
    token = websocket.query_params.get("token")
    if token != RUNNER_TOKEN or not RUNNER_TOKEN:
        await websocket.close(code=1008, reason="invalid runner token")
        return
    await websocket.accept()
    await hub.attach(websocket)
    try:
        while True:
            message = json.loads(await websocket.receive_text())
            await hub.publish(message)
    except WebSocketDisconnect:
        pass
    finally:
        hub.close_pending()
        await hub.detach(websocket)


async def proxy_request(request: Request):
    authorization = request.headers.get("authorization")
custom_token = request.headers.get("x-mcp-token")

if not (
    bearer_ok(authorization, DUST_TOKEN)
    or (DUST_TOKEN and custom_token == DUST_TOKEN)
):
        return JSONResponse({"error": "unauthorized"}, status_code=401)

    request_id = str(uuid.uuid4())
    body = await request.body()
    message = {
        "type": "http_request",
        "id": request_id,
        "method": request.method,
        "path": request.url.path,
        "query": request.url.query,
        "headers": filtered_headers(dict(request.headers)),
        "body_b64": base64.b64encode(body).decode("ascii"),
    }

    try:
        queue = await hub.send_request(message)
    except RuntimeError as exc:
        return JSONResponse({"error": str(exc)}, status_code=503)

    async def body_stream() -> AsyncIterator[bytes]:
        try:
            while True:
                item = await queue.get()
                item_type = item.get("type")
                if item_type == "chunk":
                    yield base64.b64decode(item.get("body_b64", ""))
                elif item_type == "error":
                    raise RuntimeError(item.get("error", "runner error"))
                elif item_type == "response":
                    status = int(item.get("status", 200))
                    response_headers = item.get("headers", {})
                    request.state.proxy_status = status
                    request.state.proxy_headers = response_headers
                    if item.get("body_b64"):
                        yield base64.b64decode(item["body_b64"])
                    if item.get("done", True):
                        break
                elif item_type == "done":
                    break
        finally:
            hub.finish(request_id)

    # The runner sends headers before the first body chunk. We wait for them,
    # then return a streaming response for the remaining bytes.
    first = await queue.get()
    if first.get("type") == "error":
        hub.finish(request_id)
        return JSONResponse({"error": first.get("error", "runner error")}, status_code=502)
    if first.get("type") != "response":
        hub.finish(request_id)
        return JSONResponse({"error": "invalid runner response"}, status_code=502)

    status = int(first.get("status", 200))
    response_headers = first.get("headers", {})
    first_body = base64.b64decode(first.get("body_b64", "")) if first.get("body_b64") else b""
    done = bool(first.get("done", False))

    async def stream_after_first() -> AsyncIterator[bytes]:
        try:
            if first_body:
                yield first_body
            if done:
                return
            while True:
                item = await queue.get()
                if item.get("type") == "chunk":
                    yield base64.b64decode(item.get("body_b64", ""))
                elif item.get("type") == "done":
                    return
                elif item.get("type") == "error":
                    raise RuntimeError(item.get("error", "runner error"))
        finally:
            hub.finish(request_id)

    media_type = response_headers.get("content-type")
    return StreamingResponse(
        stream_after_first(),
        status_code=status,
        headers=filtered_headers(response_headers),
        media_type=None if media_type else "application/octet-stream",
    )


@app.api_route("/mcp", methods=["GET", "POST", "DELETE", "OPTIONS"])
async def mcp_proxy(request: Request):
    return await proxy_request(request)
