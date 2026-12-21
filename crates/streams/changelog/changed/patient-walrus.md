`StreamRuntime::append_records` returns `StoreCorrupt` when a Store returns `StoreUnavailable` for an append. A Store retries an append through an outage instead.
