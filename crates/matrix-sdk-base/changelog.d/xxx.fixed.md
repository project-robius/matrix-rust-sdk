The push actions computed for sliding sync events now take the user's thread
subscriptions (MSC4306) into account, by looking them up in the state store,
when the client enabled thread subscriptions and the sliding sync keeps them up
to date (MSC4308), once it's done catching up on them. Before, the thread
subscription rules never matched, so a reply in a thread the user wasn't
subscribed to notified like any other message, and a reply in a subscribed
thread didn't notify in a room set to mentions and keywords.
