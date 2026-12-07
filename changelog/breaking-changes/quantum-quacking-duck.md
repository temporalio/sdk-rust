Removed the `tls-ring` Cargo feature; AWS-LC is now always enabled for TLS, including builds with default features disabled. The `tls-aws-lc` feature remains accepted as a compatibility no-op.
Removed `temporalio_common::telemetry::ensure_default_crypto_provider`; SDK TLS clients now select AWS-LC without process-wide initialization.
