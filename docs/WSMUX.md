# WSMux without TLS

Keep the default WSSMux on public networks. WSMux exposes both control and
user data to observation and modification, including by an active relay.
Use it only on a trusted network or inside an independently encrypted tunnel.

## Setup

1. Build this revision on both endpoints. Start with the [server](../configs/wsmux-server.toml)
   and [client](../configs/wsmux-client.toml) examples. They bind to loopback
   and forward server port 8080 to client port 9000. For separate hosts set
   both hub addresses to the server's private address and restrict access to the client.
2. Generate a unique token once with `openssl rand -hex 32`. Copy the same
   secret securely into each token file, readable only by the service user
   (mode 0600). A captured handshake permits offline guesses of weak tokens.
3. Set `protocol = "wsmux"` on both ends. Remove `ca`, `cert`, `key`, `tls`
   and `leaf_sha256`. The client may supply `name` for the HTTP Host header.
   The examples enable two-way striping. Omit both stripe options for ordinary smux.
4. Validate and restart both peers. Run the server first, then probe and start the client.

```sh
wssmux check --config configs/wsmux-server.toml
wssmux server --config configs/wsmux-server.toml

wssmux check --config configs/wsmux-client.toml
wssmux probe --config configs/wsmux-client.toml
wssmux client --config configs/wsmux-client.toml
```

Check the `protocol` field in status JSON. To restore TLS, restore the TLS
settings on both endpoints and omit `protocol` or set it to `"wssmux"`.
There is no automatic downgrade.

## Compatibility and recovery

Each connection starts with an HTTP OPTIONS challenge before WebSocket
upgrade. This adds one round trip. Both requests must reach the same peer
on the same TCP connection. The peers exchange HMAC proofs derived from a
fresh server nonce, the WebSocket key and the request path. The shared
token stays off the wire. This custom handshake requires two compatible
builds and provides no integrity protection for subsequent frames.

In WSMux, `version = "auto"` selects smux v2. [Automatic recovery](RESUME.md)
is negotiated for both smux versions. The request proof includes the
resume offer and the reply proof covers the issued ticket. Tickets are
visible on the wire. The client must authenticate each new connection.
After detecting a broken data carrier, it has up to 30 seconds to reconnect
to the same running server. Streams pause during recovery. Restarting a
peer or exhausting the recovery window can still end those streams.
