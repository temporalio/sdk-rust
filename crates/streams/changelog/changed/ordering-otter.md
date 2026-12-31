Core makes one `StreamStore::append_records` call at a time for each run and Stream. A call can have several appends of one Workflow Task attempt. After an error, Core retries the oldest append alone.
A Store writes the calls for one Stream in call order, retries an append through an outage, and keeps nothing about a call that it refused.
