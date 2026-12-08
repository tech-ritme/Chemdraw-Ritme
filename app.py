import asyncio
import base64
import hashlib
import json
import os
import uuid
from typing import Any

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, Response, StreamingResponse


app = FastAPI(
    title="ChemDraw Dust MCP bridge",
    version="0.1.2",
)


def normalize_token(value: str | None) -> str:
    if value is None:
        return ""

    value = value.strip()

    if len(value) >= 2:
        if value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1].strip()

    return value


DUST_TOKEN = normalize_token(
    os.environ.get("DUST_MCP_BEARER_TOKEN", "")
)

RUNNER_TOKEN = normalize_token(
    os.environ.get("RUNNER_TOKEN", "")
)


class RunnerHub:
    def __init__(self) -> None:
        self.websocket: WebSocket | None = None
        self.lock = asyncio.Lock()
        self.pending: dict[
            str,
            asyncio.Queue[dict[str, Any]],
        ] = {}

    async def attach(self, websocket: WebSocket) -> None:
        async with self.lock:
            if self.websocket is not None:
                await self.websocket.close(
                    code=1012,
                    reason="replaced by a newer runner",
                )

            self.websocket = websocket

    async def detach(self, websocket: WebSocket) -> None:
        async with self.lock:
            if self.websocket is websocket:
                self.websocket = None

    async def send_request(
        self,
        message: dict[str, Any],
    ) -> asyncio.Queue[dict[str, Any]]:
        async with self.lock:
            websocket = self.websocket

            if websocket is None:
                raise RuntimeError(
                    "No Windows ChemDraw runner is connected"
                )

            request_id = message["id"]
            queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

            self.pending[request_id] = queue

            try:
                await websocket.send_text(json.dumps(message))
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
            queue.put_nowait(
                {
                    "type": "error",
                    "error": "runner disconnected",
                }
            )

    def finish(self, request_id: str) -> None:
        self.pending.pop(request_id, None)


hub = RunnerHub()


def bearer_ok(
    value: str | None,
    expected: str,
) -> bool:
    if not expected or not value:
        return False

    parts = value.strip().split(None, 1)

    if len(parts) != 2:
        return False

    scheme, provided_token = parts

    return (
        scheme.lower() == "bearer"
        and normalize_token(provided_token) == expected
    )


def request_is_authorized(request: Request) -> bool:
    authorization = request.headers.get("authorization")
    custom_token = request.headers.get("x-mcp-token")

    bearer_valid = bearer_ok(
        authorization,
        DUST_TOKEN,
    )

    custom_header_valid = (
        bool(DUST_TOKEN)
        and normalize_token(custom_token) == DUST_TOKEN
    )

    return bearer_valid or custom_header_valid


def filtered_headers(
    headers: dict[str, str],
) -> dict[str, str]:
    excluded = {
        "host",
        "content-length",
        "connection",
        "transfer-encoding",
    }

    return {
        key: value
        for key, value in headers.items()
        if key.lower() not in excluded
    }


@app.get("/")
async def root() -> dict[str, Any]:
    return {
        "service": "ChemDraw Dust MCP bridge",
        "ok": True,
        "health": "/health",
        "mcp": "/mcp",
    }


@app.get("/health")
async def health() -> dict[str, Any]:
    fingerprint = ""

    if DUST_TOKEN:
        fingerprint = hashlib.sha256(
            DUST_TOKEN.encode("utf-8")
        ).hexdigest()[:12]

    return {
        "ok": True,
        "runner_connected": hub.websocket is not None,
        "auth_configured": bool(DUST_TOKEN),
        "auth_fingerprint": fingerprint,
    }


@app.websocket("/runner")
async def runner_socket(
    websocket: WebSocket,
) -> None:
    token = normalize_token(
        websocket.query_params.get("token")
    )

    if not RUNNER_TOKEN or token != RUNNER_TOKEN:
        await websocket.close(
            code=1008,
            reason="invalid runner token",
        )
        return

    await websocket.accept()
    await hub.attach(websocket)

    try:
        while True:
            raw_message = await websocket.receive_text()
            message = json.loads(raw_message)
            await hub.publish(message)

    except WebSocketDisconnect:
        pass

    finally:
        hub.close_pending()
        await hub.detach(websocket)


async def proxy_request(request: Request):
    if request.method == "OPTIONS":
        return Response(status_code=204)

    if not request_is_authorized(request):
        return JSONResponse(
            {
                "error": "unauthorized",
                "message": "Invalid MCP authentication token",
            },
            status_code=401,
        )

    request_id = str(uuid.uuid4())
    body = await request.body()

    message = {
        "type": "http_request",
        "id": request_id,
        "method": request.method,
        "path": request.url.path,
        "query": request.url.query,
        "headers": filtered_headers(
            dict(request.headers)
        ),
        "body_b64": base64.b64encode(body).decode("ascii"),
    }

    try:
        queue = await hub.send_request(message)

    except RuntimeError as exc:
        return JSONResponse(
            {"error": str(exc)},
            status_code=503,
        )

    first = await queue.get()

    if first.get("type") == "error":
        hub.finish(request_id)

        return JSONResponse(
            {
                "error": first.get(
                    "error",
                    "runner error",
                )
            },
            status_code=502,
        )

    if first.get("type") != "response":
        hub.finish(request_id)

        return JSONResponse(
            {"error": "invalid runner response"},
            status_code=502,
        )

    status = int(first.get("status", 200))
    response_headers = first.get("headers", {})

    first_body = b""

    if first.get("body_b64"):
        first_body = base64.b64decode(
            first["body_b64"]
        )

    done = bool(first.get("done", False))

    async def stream_response():
        try:
            if first_body:
                yield first_body

            if done:
                return

            while True:
                item = await queue.get()
                item_type = item.get("type")

                if item_type == "chunk":
                    body_b64 = item.get("body_b64", "")

                    if body_b64:
                        yield base64.b64decode(
                            body_b64
                        )

                elif item_type == "done":
                    return

                elif item_type == "error":
                    raise RuntimeError(
                        item.get(
                            "error",
                            "runner error",
                        )
                    )

        finally:
            hub.finish(request_id)

    response_content_type = response_headers.get(
        "content-type"
    )

    return StreamingResponse(
        stream_response(),
        status_code=status,
        headers=filtered_headers(
            response_headers
        ),
        media_type=(
            None
            if response_content_type
            else "application/octet-stream"
        ),
    )


@app.api_route(
    "/mcp",
    methods=[
        "GET",
        "POST",
        "DELETE",
        "OPTIONS",
    ],
)
async def mcp_proxy(request: Request):
    return await proxy_request(request)
