# 🪓 TCP over Bale

> **When the internet is down — grab your pickaxe and start digging.**
> Route your TCP traffic through [Bale Messenger](https://bale.ai) when every other tunnel has failed you.

```
[Your App] ──SOCKS5──▶ [client.py] ──Bale Messages──▶ [external-bot.js] ──TCP──▶ [The Internet]
```

---

## What Is This?

**TCP over Bale** is a TCP tunnel that disguises your traffic as Bale chat messages.
It turns a Bale bot and a Bale userbot into a two-ended pipe — a SOCKS5 proxy on one side, raw TCP on the other.

- Small payloads travel as **text messages**
- Large payloads are batched and sent as **document attachments**
- Frames are **sequenced, buffered, and retransmittable** — no data left behind
- Keepalive **pings** measure round-trip latency in real time

---

## Architecture

| Component | Language | Role |
|---|---|---|
| `client.py` | Python | Bale userbot · SOCKS5 proxy server |
| `external-bot.js` | Node.js | Bale bot · outbound TCP bridge |

Both sides communicate exclusively through a shared Bale chat, exchanging JSON-encoded control frames and binary data blobs.

### Frame Types

| Kind | Direction | Description |
|---|---|---|
| `open` | → server | Request a new TCP connection |
| `opened` / `open_error` | ← server | Connection result |
| `data` | ↔ | Inline base64 payload chunk |
| `data_file` | ↔ | Binary attachment for large payloads |
| `close` | ↔ | Graceful connection teardown |
| `ping` / `pong` | ↔ | Latency measurement |
| `resend_request` | ↔ | Request retransmission of a lost frame |

---

## Setup

### Prerequisites

- A Bale **userbot** session (for `client.py`)
- A Bale **bot token** (for `external-bot.js`)
- A shared Bale chat/channel that both sides can read and write
- Python 3.11+ with `aiobale`
- Node.js 18+ with `npm install`

### Installation

```bash
# Node.js side
npm install

# Python side
pip install aiobale
```

### Environment Variables

Create a `.env` file in the project root:

```env
# ── Required ──────────────────────────────────────────
CHAT_ID=              # Bale chat ID shared by both sides
EXTERNAL_BOT_TOKEN=   # Bot token for external-bot.js

# ── SOCKS5 Proxy (client.py) ──────────────────────────
SOCKS_HOST=127.0.0.1  # default
SOCKS_PORT=1080       # default

# ── Tuning ────────────────────────────────────────────
MESSAGE_CHUNK_BYTES=1800       # max inline text chunk size
ATTACHMENT_THRESHOLD_BYTES=32768  # size above which attachments are used
ATTACHMENT_MAX_BYTES=8388608   # hard cap per attachment (8 MB)
SEND_FLUSH_MS=40               # outbound buffer flush delay
RESEND_CACHE_SIZE=512          # number of recent frames kept for retransmission

# ── Timeouts ──────────────────────────────────────────
CONNECT_TIMEOUT_MS=15000       # server-side TCP connect timeout
OPEN_TIMEOUT=30                # client-side open handshake timeout (seconds)
STARTUP_DELAY=3                # client startup grace period (seconds)

# ── Observability ─────────────────────────────────────
TUNNEL_DEBUG=events,timing     # comma-separated flags (or "all")
STATS_INTERVAL_MS=2000         # throughput stats print interval
PING_INTERVAL_MS=5000          # keepalive ping interval

# ── Reliability ───────────────────────────────────────
DOWNLOAD_RETRY_ATTEMPTS=3      # retries for failed attachment downloads
DOWNLOAD_RETRY_DELAY_MS=750    # delay between download retries
```

---

## Running

**Start the server** (on your exit node):

```bash
node external-bot.js
```

**Start the client** (on your local machine):

```bash
python3 client.py
```

**Point your apps** at the SOCKS5 proxy:

```
Host: 127.0.0.1  (or SOCKS_HOST)
Port: 1080       (or SOCKS_PORT)
```

---

## Debug Flags

Pass any combination to `TUNNEL_DEBUG`, or use `all` to enable everything:

| Flag | What it shows |
|---|---|
| `events` | Connection lifecycle, send/receive activity |
| `buffer` | Outbound buffering and flush decisions |
| `files` | Attachment send/receive and download retries |
| `close` | Connection teardown and graceful close sequencing |
| `timing` | Millisecond timing for every major operation |
| `stats` | Periodic throughput, total bytes, ping RTT |
| `resend` | Frame cache hits/misses and retransmission requests |
| `all` | Everything above |

---

## Limitations

- Only SOCKS5 **CONNECT** is supported — UDP associate and bind are not implemented
- Throughput is bounded by Bale's message rate limits and attachment upload speed
- Both sides must share the same `CHAT_ID` and be online simultaneously
- This is a hobby tunnel, not a production VPN — treat it accordingly

---

## How It Handles Packet Loss

If a frame is never acknowledged or arrives out of order:

1. The receiver detects a sequence gap
2. A `resend_request` is sent back to the sender
3. The sender looks up the frame in its **resend cache** (last `RESEND_CACHE_SIZE` frames)
4. The frame is retransmitted — large frames as attachments, small ones inline
5. In-order delivery is restored before data is written to the socket

---

## License

Do whatever you want. If Bale becomes your only working internet connection, you're already in uncharted territory anyway. 🪓
