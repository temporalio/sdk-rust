`StreamRuntime::read_records` returns a Record of any size, and no longer returns `Unsupported` for a Record over `max_record_bytes`. That limit applies only to appends.
