"""
End-to-end integration test for Hermes WebChat plugin.

Starts the WebSocket server and simulates a gateway message handler.
Verifies the full pipeline: connect → receive message → dispatch →
handle_message → send response → client receives it.
"""
import asyncio
import json
import sys
import os

sys.path.insert(0, os.path.expanduser("~/.hermes/hermes-agent"))
os.environ.setdefault("WEBCHAT_HOST", "127.0.0.1")
os.environ.setdefault("WEBCHAT_PORT", "18765")

from gateway.platforms.base import MessageEvent
from gateway.platform_registry import platform_registry, PlatformEntry


async def test_e2e():
    print("=== E2E Integration Test: Hermes WebChat ===\n")

    # 1. Register platform
    from adapter import register

    class FakeManifest:
        name = "hermes-webchat"

    class FakeCtx:
        manifest = FakeManifest()
        def register_platform(self, **kw):
            entry = PlatformEntry(
                name=kw["name"], label=kw["label"],
                adapter_factory=kw["adapter_factory"],
                check_fn=kw["check_fn"],
                required_env=kw.get("required_env", []),
                install_hint=kw.get("install_hint", ""),
                source="plugin", plugin_name="hermes-webchat",
                emoji=kw.get("emoji", "🌐"),
                allow_update_command=kw.get("allow_update_command", True),
                platform_hint=kw.get("platform_hint", ""),
            )
            platform_registry.register(entry)

    register(FakeCtx())
    print("[PASS] Platform registered")

    # 2. Create adapter
    from adapter import WebSocketServerAdapter

    class FakeConfig:
        enabled = True
        token = ""
        extra = {"host": "127.0.0.1", "port": 18765, "allowed_origins": "*"}

    adapter = WebSocketServerAdapter(FakeConfig())

    # 3. Install a mock message handler (simulates gateway runner)
    received_events = []

    async def mock_handler(event: MessageEvent):
        received_events.append(event)
        # Simulate Hermes processing delay
        await asyncio.sleep(0.2)
        # Send a response through the adapter
        result = await adapter.send(
            event.source.chat_id,
            f"Echo: {event.text} (processed by Hermes)"
        )
        return result

    adapter.set_message_handler(mock_handler)
    print("[PASS] Mock message handler installed")

    # 4. Start the WebSocket server
    success = await adapter.connect()
    assert success, "Server should start"
    print(f"[PASS] Server listening on ws://127.0.0.1:18765")

    # 5. Connect a test client and send a message
    try:
        import websockets
        async with websockets.connect("ws://127.0.0.1:18765") as ws:
            print("[PASS] Client connected")

            # Send message
            await ws.send(json.dumps({
                "type": "message",
                "text": "Hola Hermes!",
                "sessionId": "e2e-test-001",
            }))
            print("[PASS] Message sent: 'Hola Hermes!'")

            # Wait for session registration
            for _ in range(10):
                if "e2e-test-001" in adapter._chat_to_ws:
                    break
                await asyncio.sleep(0.1)
            assert "e2e-test-001" in adapter._chat_to_ws
            print("[PASS] Session registered")

            # Read frames: should get typing indicator + response token + done
            frames = []
            for i in range(3):
                raw = await asyncio.wait_for(ws.recv(), timeout=10.0)
                frames.append(json.loads(raw))

            # Verify protocol
            assert frames[0]["type"] == "status", f"Expected status, got {frames[0]['type']}"
            assert frames[0]["status"] == "typing"
            print(f"[PASS] Frame 1: typing indicator")

            assert frames[1]["type"] == "token", f"Expected token, got {frames[1]['type']}"
            assert "Echo: Hola Hermes!" in frames[1]["text"]
            print(f"[PASS] Frame 2: token: '{frames[1]['text']}'")

            assert frames[2]["type"] == "done", f"Expected done, got {frames[2]['type']}"
            print(f"[PASS] Frame 3: done ({frames[2]['messageId']})")

        # 6. Verify the handler received the event
        assert len(received_events) == 1, \
            f"Expected 1 event, got {len(received_events)}"
        assert received_events[0].text == "Hola Hermes!", \
            f"Wrong text: {received_events[0].text}"
        print(f"[PASS] Handler received: '{received_events[0].text}'")
        print(f"       Platform: {received_events[0].source.platform}")
        print(f"       Chat ID: {received_events[0].source.chat_id}")

    except Exception as e:
        print(f"[FAIL] {e}")
        import traceback
        traceback.print_exc()
        raise
    finally:
        await adapter.disconnect()
        print("[PASS] Server stopped")

    print("\n=== All E2E tests passed! ===")
    print("Summary: WebSocket → Adapter → handle_message → send → client ✓")


if __name__ == "__main__":
    asyncio.run(test_e2e())
