# Hermes WebChat

WebSocket server platform adapter for Hermes Agent. Exposes a WebSocket endpoint
so web widgets and custom frontends can chat with Hermes using a simple JSON protocol.

Each connection becomes a Hermes session with full access to skills, memory, tools,
and cron delivery.

## Protocol

```
Client → Server:  {"type":"message","text":"Hello","sessionId":"abc-123"}
Server → Client:  {"type":"token","text":"Hi! "}
Server → Client:  {"type":"done","messageId":"msg_1"}
Server → Client:  {"type":"status","status":"typing"}
Server → Client:  {"type":"error","text":"..."}
```

## Installation

```bash
git clone https://github.com/Jabar42/hermes-webchat \
  ~/.hermes/plugins/hermes-webchat
```

Hermes auto-discovers plugins in `~/.hermes/plugins/`. No build step required.

## Configuration

In your Hermes profile's `config.yaml`:

```yaml
plugins:
  enabled:
    - hermes-webchat

platforms:
  webchat:
    enabled: true
    extra:
      host: "0.0.0.0"
      port: 8765
```

## Requirements

- Python 3.11+
- `websockets` library (`pip install websockets`)

## Author

Tp3studio — [@Jabar42](https://github.com/Jabar42)
