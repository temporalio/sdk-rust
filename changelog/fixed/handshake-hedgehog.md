`ConnectionOptions::connect_timeout` now also bounds the TLS handshake, so connecting or reconnecting to a server that accepts TCP but never completes the handshake fails instead of hanging.
