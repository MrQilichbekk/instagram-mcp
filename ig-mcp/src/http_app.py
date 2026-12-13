"""
Streamable HTTP transport for the Instagram MCP server.

Serves MCP statelessly at ``/<MCP_SECRET>/mcp`` as a plain ASGI app, suitable for
serverless platforms such as Vercel. ``/cron/karusel`` posts the next scheduled
carousel and ``/<MCP_SECRET>/karusel`` reports on the queue. Run locally with:

    uvicorn src.http_app:app --port 8000
"""

import hmac
import os
from datetime import datetime, timezone
from functools import lru_cache

import httpx
import structlog
from mcp.server.lowlevel import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.types import Receive, Scope, Send

from . import carousel_cron, story_cron
from .instagram_client import InstagramClient
from .instagram_mcp_server import InstagramMCPServer, request_instagram_client

logger = structlog.get_logger(__name__)

MCP_PATH = "/mcp"
CRON_PATH = "/cron/karusel"
STORY_PATH = "/cron/story"
STATUS_PATH = "/karusel"


@lru_cache(maxsize=1)
def _get_mcp_server() -> Server:
    return InstagramMCPServer().server


def _is_authorized(path: str, endpoint: str = MCP_PATH) -> bool:
    secret = os.environ.get("MCP_SECRET", "")
    if not secret:
        logger.error("MCP_SECRET is not set; rejecting all requests")
        return False
    expected = f"/{secret}{endpoint}"
    return hmac.compare_digest(path.rstrip("/").encode(), expected.encode())


async def _handle_lifespan(receive: Receive, send: Send) -> None:
    while True:
        message = await receive()
        if message["type"] == "lifespan.startup":
            await send({"type": "lifespan.startup.complete"})
        elif message["type"] == "lifespan.shutdown":
            await send({"type": "lifespan.shutdown.complete"})
            return


async def _handle_schedule(
    scope: Scope, receive: Receive, send: Send, job: str
) -> None:
    headers = dict(scope["headers"])
    oidc_token = headers.get(b"x-vercel-oidc-token", b"").decode()
    secret = os.environ["MCP_SECRET"]
    client = InstagramClient()
    try:
        async with httpx.AsyncClient(timeout=30.0) as http:
            store = carousel_cron.make_store(http, oidc_token)
            now = datetime.now(timezone.utc)
            if job == "status":
                body = await carousel_cron.status(store, client, secret)
                body["story"] = await story_cron.status(store, secret, now)
            else:
                cron = story_cron if job == "story" else carousel_cron
                outcome = await cron.run(store, client, secret, now)
                logger.info("Cron", job=job, outcome=outcome)
                body = {"ok": True}  # the endpoint is public, so say nothing more
        response = JSONResponse(body)
    except Exception as e:
        logger.error("Cron failed", job=job, error_type=type(e).__name__)
        response = JSONResponse({"ok": False, "xato": type(e).__name__}, 500)
    finally:
        await client.close()
    await response(scope, receive, send)


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    """ASGI entry point."""
    if scope["type"] == "lifespan":
        await _handle_lifespan(receive, send)
        return
    if scope["type"] != "http":
        return

    if scope["method"] == "GET":
        if scope["path"] == CRON_PATH:
            await _handle_schedule(scope, receive, send, "carousel")
            return
        if scope["path"] == STORY_PATH:
            await _handle_schedule(scope, receive, send, "story")
            return
        if _is_authorized(scope["path"], STATUS_PATH):
            await _handle_schedule(scope, receive, send, "status")
            return

    if not _is_authorized(scope["path"]):
        await PlainTextResponse("Not Found", status_code=404)(scope, receive, send)
        return

    # Hide the secret from everything downstream of this check.
    scope = {**scope, "path": MCP_PATH, "raw_path": MCP_PATH.encode()}

    # A session manager can only be run once, so each request gets its own; this
    # also avoids relying on ASGI lifespan events, which serverless runtimes may skip.
    session_manager = StreamableHTTPSessionManager(
        app=_get_mcp_server(), stateless=True, json_response=True
    )
    client = InstagramClient()
    token = request_instagram_client.set(client)
    try:
        async with session_manager.run():
            await session_manager.handle_request(scope, receive, send)
    finally:
        request_instagram_client.reset(token)
        await client.close()
