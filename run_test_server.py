"""
Standalone script to run the Hermes WebChat adapter for testing.

Starts just the WebSocket server without the full gateway.
Connections receive a simple echo response to verify the flow.
"""
import asyncio
import json
import sys
import os

sys.path.insert(0, os.path.expanduser("~/.hermes/hermes-agent"))
os.environ.setdefault("WEBCHAT_HOST", "127.0.0.1")
os.environ.setdefault("WEBCHAT_PORT", "8765")

from adapter import check_webchat_requirements
from gateway.platform_registry import platform_registry, PlatformEntry


async def main():
    # Register the platform
    from adapter import register

    class FakeCtx:
        manifest = type("m", (), {"name": "hermes-webchat"})()
        def register_platform(self, **kw):
            entry = PlatformEntry(
                name=kw["name"], label=kw["label"],
                adapter_factory=kw["adapter_factory"],
                check_fn=kw["check_fn"],
                required_env=[], install_hint="",
                source="plugin", plugin_name="hermes-webchat",
                emoji="🌐", allow_update_command=True,
                platform_hint="",
            )
            platform_registry.register(entry)

    register(FakeCtx())

    if not check_webchat_requirements():
        print("ERROR: websockets not available")
        sys.exit(1)

    from adapter import WebSocketServerAdapter

    class FakeConfig:
        enabled = True
        token = ""
        extra = {"host": "127.0.0.1", "port": 8765, "allowed_origins": "*"}

    adapter = WebSocketServerAdapter(FakeConfig())

    # Install a mock handler that echoes back
    async def echo_handler(event):
        await asyncio.sleep(0.5)  # simulate thinking
        result = await adapter.send(
            event.source.chat_id,
            f"🙏 Hola, soy Ananda. Recibí tu mensaje: \"{event.text[:80]}\""
        )
        return result

    adapter.set_message_handler(echo_handler)

    success = await adapter.connect()
    if not success:
        print("ERROR: Failed to start server")
        sys.exit(1)

    print(f"🌐 Hermes WebChat test server running on ws://127.0.0.1:8765")
    print(f"   Connect with the widget and send a message.")
    print(f"   Press Ctrl+C to stop.")

    try:
        # Keep running
        await asyncio.Future()
    except KeyboardInterrupt:
        pass
    finally:
        await adapter.disconnect()
        print("\nServer stopped.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
