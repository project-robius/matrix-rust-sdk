[**breaking**] `BaseClient::process_sliding_sync` takes a new
`syncs_thread_subscriptions` argument, saying whether the sliding sync keeps the
thread subscriptions in the store up to date, so the push actions it computes
can check them.
