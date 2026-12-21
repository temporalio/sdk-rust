A Workflow no longer stalls on a Worker after a Query reaches a cached run that fails to apply new History events. The Worker evicts that run, and the next Workflow Task replays it from History.
