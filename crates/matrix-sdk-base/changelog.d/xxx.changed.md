[**breaking**] `BaseClient::process_sliding_sync` takes a new
`with_thread_subscriptions` argument, saying whether the push actions it
computes can check the user's thread subscriptions (MSC4306) in the state store.
