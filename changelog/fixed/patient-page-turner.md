Workflow replay skips timed-out tasks even when the task starts at the end of a History page.
Workflow queries preserve recorded results across History page boundaries.
Stream reads resume after the last returned Record and keep the same offset after an empty page.
Stream readers can replace writes from a retried Workflow Task while retaining writes from completed tasks.
Local Activity Stream writes keep their original Producer across timer-backed retries and worker eviction.
