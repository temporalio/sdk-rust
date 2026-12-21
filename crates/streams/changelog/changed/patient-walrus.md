`StreamRuntime::append_records` returns `StoreCorrupt` when a Store returns `StoreUnavailable` for an append, because a Store retries an append through an outage.
