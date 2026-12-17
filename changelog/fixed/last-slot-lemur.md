Worker shutdown now waits until every Nexus task slot is released, as it does for workflow and activity slots, so a custom slot supplier no longer sees a Nexus slot released after shutdown finishes.
