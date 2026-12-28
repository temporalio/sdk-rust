`AppendRecordsResponse` has no `first_offset`, and a Store can leave `last_offset` empty. `StreamRuntime::append_records` checks the offset only when the Store sets one.
