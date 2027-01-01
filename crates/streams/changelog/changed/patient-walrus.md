`StreamRuntime::append_records` returns `StoreCorrupt` if a Store returns `StoreUnavailable` for an append, because a Store must retry an append through an outage.
