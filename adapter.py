"""
WebSocket Server platform adapter for Hermes Agent.

Exposes a WebSocket endpoint so web widgets and custom frontends can chat
with Hermes using a simple JSON protocol.

Protocol (JSON lines over WebSocket):

  Client -> Server:
    {"type":"message","text":"Hello","sessionId":"abc-123"}

  Server -> Client:
    {"type":"token","text":"Hello! "}     (one or more response chunks)
    {"type":"done","messageId":"msg_1"}   (end of response)
    {"type":"status","status":"typing"}   (activity indicator)
    {"type":"error","text":"..."}          (error message)

Configuration (config.yaml):

  platforms:
    webchat:
      enabled: true
      extra:
        host: "0.0.0.0"        # default
        port: 8765              # default
        allowed_origins: "*"    # default (comma-separated or *)
"""

import asyncio
import json
import logging
import os
import uuid
from typing import Any, Dict, Optional

try:
    import websockets
    import websockets.exceptions as ws_exc
    from websockets.asyncio.server import ServerConnection

    WEBSOCKETS_AVAILABLE = True
except ImportError:
    WEBSOCKETS_AVAILABLE = False
    ServerConnection = None  # type: ignore[assignment]

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)

logger = logging.getLogger(__name__)

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8765


def check_webchat_requirements() -> bool:
    """Check if websockets dependency is available."""
    if not WEBSOCKETS_AVAILABLE:
        return False
    return True


class WebSocketServerAdapter(BasePlatformAdapter):
    """
    WebSocket server adapter for Hermes Agent.

    Runs a WebSocket server that accepts connections from web widgets.
    Each connection is mapped to a session via its ``sessionId``.
    """

    supports_code_blocks: bool = False
    supports_async_delivery: bool = True
    splits_long_messages: bool = False

    def __init__(self, config: PlatformConfig):
        # Use Platform("webchat") — creates a dynamic Platform member
        # via _missing_() since our plugin is registered in the registry.
        super().__init__(config, Platform("webchat"))

        extra = config.extra or {}

        self._host: str = os.getenv("WEBCHAT_HOST") or extra.get(
            "host", DEFAULT_HOST
        )
        self._port: int = int(
            os.getenv("WEBCHAT_PORT") or extra.get("port", DEFAULT_PORT)
        )
        raw_origins = os.getenv("WEBCHAT_ALLOWED_ORIGINS") or extra.get(
            "allowed_origins", "*"
        )
        self._allowed_origins: set = (
            {"*"}
            if raw_origins == "*"
            else set(o.strip() for o in raw_origins.split(",") if o.strip())
        )

        # WebSocket server state
        self._server: Any = None
        self._connections: Dict[str, ServerConnection] = {}
        self._chat_to_ws: Dict[str, ServerConnection] = {}

        # Per-connection message ID counter (for SendResult)
        self._msg_counters: Dict[str, int] = {}

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        """Start the WebSocket server."""
        if not WEBSOCKETS_AVAILABLE:
            logger.warning(
                "[%s] websockets not installed. Run: pip install websockets",
                self.name,
            )
            return False

        try:
            self._server = await websockets.serve(
                self._handle_connection,
                self._host,
                self._port,
                compression=None,
                max_size=2**20,  # 1 MB max message
            )
            logger.info(
                "[%s] WebSocket server listening on ws://%s:%s",
                self.name,
                self._host,
                self._port,
            )
            self._running = True
            return True
        except Exception as e:
            logger.error(
                "[%s] Failed to start WebSocket server: %s", self.name, e
            )
            return False

    async def disconnect(self) -> None:
        """Stop the WebSocket server and close all connections."""
        self._running = False

        # Close all active connections
        for chat_id, conn in list(self._chat_to_ws.items()):
            try:
                await conn.close(1001, "Server shutting down")
            except Exception:
                pass
        self._connections.clear()
        self._chat_to_ws.clear()
        self._msg_counters.clear()

        if self._server:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        logger.info("[%s] WebSocket server stopped", self.name)

    # ------------------------------------------------------------------
    # Connection handler
    # ------------------------------------------------------------------

    async def _handle_connection(self, conn: ServerConnection) -> None:
        """
        Handle a single WebSocket connection.

        1. Wait for the first message (must include sessionId)
        2. Register the connection for that session
        3. Forward subsequent messages to Hermes
        """
        client_info = conn.request.headers.get("Origin", "unknown")
        logger.info(
            "[%s] New WebSocket connection from %s",
            self.name,
            client_info,
        )

        # We need to associate this connection with a sessionId.
        # The first message MUST include a sessionId.
        session_id: Optional[str] = None

        try:
            async for raw in conn:
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError:
                    await self._send_error(conn, "Invalid JSON")
                    continue

                msg_type = data.get("type", "")

                if msg_type == "ping":
                    await conn.send(json.dumps({"type": "pong"}))
                    continue

                if msg_type != "message":
                    continue

                text = data.get("text", "")
                sid = data.get("sessionId") or data.get("session_id") or ""

                if not sid:
                    await self._send_error(
                        conn, "sessionId is required"
                    )
                    continue

                # Register/re-register connection for this session
                old_conn = self._chat_to_ws.get(sid)
                if old_conn and old_conn is not conn:
                    try:
                        await old_conn.close(
                            1000, "Replaced by new connection"
                        )
                    except Exception:
                        pass

                self._chat_to_ws[sid] = conn
                session_id = sid

                # Build SessionSource and MessageEvent
                source = self.build_source(
                    chat_id=sid,
                    chat_name=f"WebChat {sid[:8]}",
                    chat_type="dm",
                    user_id=sid,
                    user_name=data.get("userName", "Web User"),
                )

                event = MessageEvent(
                    text=text,
                    message_type=MessageType.TEXT,
                    source=source,
                    message_id=f"ws_{uuid.uuid4().hex[:12]}",
                    timestamp=__import__(
                        "datetime"
                    ).datetime.now(),
                )

                logger.debug(
                    "[%s] Dispatching message from session %s: %s...",
                    self.name,
                    sid,
                    text[:80],
                )

                await self.handle_message(event)

        except ws_exc.ConnectionClosed:
            logger.debug(
                "[%s] WebSocket connection closed (session=%s)",
                self.name,
                session_id,
            )
        except Exception as e:
            logger.warning(
                "[%s] WebSocket handler error: %s", self.name, e
            )
        finally:
            # Clean up mapping
            if session_id:
                self._chat_to_ws.pop(session_id, None)

    # ------------------------------------------------------------------
    # Outbound messaging
    # ------------------------------------------------------------------

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send a response message to the WebSocket client."""
        conn = self._chat_to_ws.get(chat_id)
        if conn is None:
            return SendResult(
                success=False,
                error=f"No active WebSocket connection for session {chat_id[:12]}",
            )

        msg_id = f"msg_{uuid.uuid4().hex[:8]}"

        try:
            await conn.send(
                json.dumps({"type": "token", "text": content})
            )
            await conn.send(
                json.dumps({"type": "done", "messageId": msg_id})
            )
            return SendResult(success=True, message_id=msg_id)
        except ws_exc.ConnectionClosed:
            self._chat_to_ws.pop(chat_id, None)
            return SendResult(
                success=False, error="WebSocket connection closed"
            )
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def send_typing(
        self, chat_id: str, metadata=None
    ) -> None:
        """Send a typing indicator to the WebSocket client."""
        conn = self._chat_to_ws.get(chat_id)
        if conn is None:
            return
        try:
            await conn.send(
                json.dumps({"type": "status", "status": "typing"})
            )
        except ws_exc.ConnectionClosed:
            self._chat_to_ws.pop(chat_id, None)
        except Exception:
            pass

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
    ) -> SendResult:
        """Send an image URL to the WebSocket client."""
        conn = self._chat_to_ws.get(chat_id)
        if conn is None:
            return SendResult(
                success=False,
                error=f"No active connection for {chat_id[:12]}",
            )

        msg_id = f"img_{uuid.uuid4().hex[:8]}"
        try:
            payload = {"type": "image", "url": image_url}
            if caption:
                payload["caption"] = caption
            await conn.send(json.dumps(payload))
            await conn.send(
                json.dumps({"type": "done", "messageId": msg_id})
            )
            return SendResult(success=True, message_id=msg_id)
        except ws_exc.ConnectionClosed:
            self._chat_to_ws.pop(chat_id, None)
            return SendResult(
                success=False, error="WebSocket connection closed"
            )
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def get_chat_info(
        self, chat_id: str
    ) -> Dict[str, Any]:
        """Return basic info about a chat/session."""
        conn = self._chat_to_ws.get(chat_id)
        return {
            "name": f"WebChat {chat_id[:8]}",
            "type": "dm",
            "connected": conn is not None,
        }

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _send_error(self, conn: ServerConnection, text: str) -> None:
        """Send an error frame to a WebSocket connection."""
        try:
            await conn.send(json.dumps({"type": "error", "text": text}))
        except Exception:
            pass

    async def _send_status(
        self, conn: ServerConnection, status: str
    ) -> None:
        """Send a status frame."""
        try:
            await conn.send(json.dumps({"type": "status", "status": status}))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Plugin registration entry point
# ---------------------------------------------------------------------------


def _build_adapter(config):
    """Factory wrapper that constructs WebSocketServerAdapter."""
    return WebSocketServerAdapter(config)


def register(ctx) -> None:
    """Plugin entry point — called by the Hermes plugin system."""
    ctx.register_platform(
        name="webchat",
        label="WebChat (WebSocket)",
        adapter_factory=_build_adapter,
        check_fn=check_webchat_requirements,
        # No env vars required — all have sensible defaults
        required_env=[],
        install_hint="pip install websockets",
        # Display
        emoji="🌐",
        allow_update_command=True,
        # Platform hint for the LLM
        platform_hint=(
            "You are talking to a user through a web chat widget. "
            "The user is on your website and needs assistance. "
            "Respond conversationally and helpfully. Plain text only."
        ),
    )
