# Durable preset session reconnect window

Reproduces a second defect in the broker-side MQTT5 TCP/TLS/WebSocket
transport. A configured persistent preset session is in the routing tree
when the same authenticated client reconnects, but the newly allocated
transport has no subscription entries until SUBSCRIBE. A QoS2 publication
routed during this window used to finish as a successful zero-byte send,
without a SQLite delivery row.

The fix keeps only matching explicitly configured durable preset traffic as
an original SQLite row during that initial window. It neither installs a
subscription nor sends the queued packet before normal subscription processing.
It is disabled for clean start, zero session expiry, a different client,
unmatched topic, QoS0, and after any SUBSCRIBE/UNSUBSCRIBE packet.
Existing SQLite cap and reference ownership still apply.

Run against a broker-enabled MQTT5 SQLite build (Python 3.10+, paho-mqtt 2.x;
OpenSSL for TLS). The script creates a new temporary local-only broker,
simulated upstream, and persistent Paho subscriber. No real site endpoints.

```sh
python3 reconnect_window.py ./nanomq-old --restart --expect-gap
python3 reconnect_window.py ./nanomq-fixed --restart --transport tcp --count 1000
python3 reconnect_window.py ./nanomq-fixed --restart --transport tls --count 1000
python3 reconnect_window.py ./nanomq-fixed --restart --transport ws --count 1000
python3 reconnect_window.py ./nanomq-fixed --clean
python3 reconnect_window.py ./nanomq-fixed --no-preset
python3 reconnect_window.py ./nanomq-fixed --unsubscribe
```

Observed against the prior backpressure candidate: 100/100 upstream PUBCOMP,
zero durable rows and zero reader callbacks after the delayed SUBSCRIBE.
Patched TCP/TLS/WS each preserved and delivered all 1000 after actual broker
process recreation, with no duplicates. Three negative cases stored and
delivered zero (intentional absence of active eligible subscription).
This is independent loopback evidence, not proof that every field gap
has this cause or that the upstream acknowledgements are crash-durable.
