The push actions computed for sliding sync events can now take the user's thread
subscriptions (MSC4306) into account, by looking them up in the state store.
Before, the thread subscription rules never matched, so a reply in a thread the
user wasn't subscribed to notified like any other message, and a reply in a
subscribed thread didn't notify in a room set to mentions and keywords.
