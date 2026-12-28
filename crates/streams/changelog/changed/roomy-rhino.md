`StreamRuntime::read_records` returns a Record of any size. It returned `Unsupported` for a Record over `max_record_bytes`, which is now a limit for appends only.
