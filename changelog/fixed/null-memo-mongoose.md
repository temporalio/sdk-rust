Upserting a workflow memo value that serializes to the same payload as a removal, such as `()`, now returns an error instead of keeping the value in the workflow while the server deletes the key.
