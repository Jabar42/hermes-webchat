"""
Test the Hermes WebChat plugin adapter.

Starts the WebSocket server, connects a test client, sends a message,
and verifies the connection lifecycle works.
"""
import asyncio
import json
import sys
import os

# Add Hermes agent to path
sys.path.insert(0, os.path.expanduser("~/.hermes/hermes-agent"))
os.environ.setdefault("WEBCHAT_HOST", "127.0.0.1")
os.environ.setdefault("WEBCHAT_PORT", "18765")

from adapter import WebSocketServerAdapter, check_webchat_requirements


class FakeConfig:
    """Minimal mock for PlatformConfig."""
    def __init__(self):
        self.enabled = True
        self.token = ""
        self.extra = {
            "host": "127.0.0.1",
            "port": 18765,
            "allowed_origins": "*",
        }


async def test_plugin():
    print("=== Test Hermes WebChat Plugin ===\n")

    # 1. Check requirements
    assert check_webchat_requirements(), "websockets should be available"
    print("[PASS] Requirements check: OK")

    # 2. Register platform (simulates what Hermes plugin system does)
    from adapter import register
    from gateway.platform_registry import platform_registry, PlatformEntry

    # Simulate what PluginContext.register_platform does
    def _fake_register_platform(**kw):
        entry = PlatformEntry(
            name=kw['name'],
            label=kw['label'],
            adapter_factory=kw['adapter_factory'],
            check_fn=kw['check_fn'],
            required_env=kw.get('required_env', []),
            install_hint=kw.get('install_hint', ''),
            source='plugin',
            plugin_name='hermes-webchat',
            emoji=kw.get('emoji', '🌐'),
            allow_update_command=kw.get('allow_update_command', True),
            platform_hint=kw.get('platform_hint', ''),
        )
        platform_registry.register(entry)

    class FakeManifest:
        name = 'hermes-webchat'

    class FakeCtx:
        def register_platform(self, **kw):
            _fake_register_platform(**kw)
        manifest = FakeManifest()

    register(FakeCtx())
    print("[PASS] Platform registered at platform_registry")

    # 3. Create adapter
    config = FakeConfig()
    adapter = WebSocketServerAdapter(config)
    print(f"[PASS] Adapter created: {adapter.__class__.__name__}")
    print(f"       Platform: {adapter.platform}")
    print(f"       Host: {adapter._host}:{adapter._port}")

    # 4. Start server
    success = await adapter.connect()
    assert success, "Server should start"
    print("[PASS] Server started on ws://127.0.0.1:18765")

    # 5. Connect a test client
    try:
        import websockets
        async with websockets.connect("ws://127.0.0.1:18765") as ws:
            print("[PASS] Client connected")

            # Send a message (will time out since no real gateway runner)
            await ws.send(json.dumps({
                "type": "message",
                "text": "Hola, prueba!",
                "sessionId": "test-session-001",
            }))
            print("[PASS] Message sent")

            # We can't fully test handle_message without a gateway runner,
            # but we can verify the connection was registered
            # Wait briefly for the handler to process the message
            for _ in range(10):
                if "test-session-001" in adapter._chat_to_ws:
                    break
                await asyncio.sleep(0.1)
            assert "test-session-001" in adapter._chat_to_ws, \
                "Session should be registered"
            print("[PASS] Session registered in adapter")

            # Test typing indicator
            await adapter.send_typing("test-session-001")
            print("[PASS] Typing indicator sent")

            # Test send
            result = await adapter.send(
                "test-session-001",
                "¡Hola! Soy Hermes, ¿en qué te ayudo?"
            )
            assert result.success, f"Send should succeed: {result}"
            print(f"[PASS] Message sent back to client: {result.message_id}")

            # Read frames from WebSocket (status, token, done)
            frame1 = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
            print(f"       Frame 1: type={frame1.get('type')}")

            frame2 = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
            print(f"       Frame 2: type={frame2.get('type')}, "
                  f"text={str(frame2.get('text', ''))[:60]}")

            frame3 = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
            print(f"       Frame 3: type={frame3.get('type')}, "
                  f"messageId={frame3.get('messageId')}")

            # Verify protocol: status → token → done
            assert frame1["type"] == "status", \
                f"First frame should be status, got {frame1['type']}"
            assert frame2["type"] == "token", \
                f"Second frame should be token, got {frame2['type']}"
            assert frame3["type"] == "done", \
                f"Third frame should be done, got {frame3['type']}"
            print("[PASS] Protocol frames correct")

    except Exception as e:
        print(f"[FAIL] Client test error: {e}")
        raise
    finally:
        # 6. Stop server
        await adapter.disconnect()
        print("[PASS] Server stopped")

    print("\n=== All tests passed! ===")


if __name__ == "__main__":
    asyncio.run(test_plugin())
