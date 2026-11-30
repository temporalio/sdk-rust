Fix workflow replay failures when a worker reloads history that spans multiple pages, including false nondeterminism in workflows that use patch markers or activity cancellation.
Workflows configured to fail on nondeterminism now report the failure without waiting for the remaining history pages.
