# Bale TCP Tunnel

This project now runs a TCP-over-Bale tunnel:

- `client.py`: Bale userbot client + local SOCKS5 proxy
- `external-bot.js`: Bale bot server + outbound TCP bridge

## Environment

Set these in `.env`:

- `CHAT_ID`: Bale chat/channel/user id shared by client and bot
- `EXTERNAL_BOT_TOKEN`: Bale bot token for `external-bot.js`
- `SOCKS_HOST`: optional, default `127.0.0.1`
- `SOCKS_PORT`: optional, default `1080`
- `MESSAGE_CHUNK_BYTES`: optional, default `1800`
- `ATTACHMENT_THRESHOLD_BYTES`: optional, default `32768`
- `ATTACHMENT_MAX_BYTES`: optional, default `8388608`
- `SEND_FLUSH_MS`: optional, default `40`
- `TUNNEL_DEBUG`: optional comma-separated flags, default `events,timing`
- `STATS_INTERVAL_MS`: optional, default `2000`
- `PING_INTERVAL_MS`: optional, default `5000`
- `CONNECT_TIMEOUT_MS`: optional, default `15000`
- `OPEN_TIMEOUT`: optional, default `30`

## Run

Server side:

```bash
node external-bot.js
```

Client side:

```bash
python3 client.py
```

Then point apps at the SOCKS5 proxy on `SOCKS_HOST:SOCKS_PORT`.

## Notes

- Only SOCKS5 `CONNECT` is implemented.
- UDP associate and bind are not implemented.
- Small payloads are sent as Bale text messages; larger payloads are batched and sent as Bale document attachments.
- Useful debug flags include `events`, `buffer`, `files`, `close`, `timing`, and `stats`; use `all` to enable everything.
