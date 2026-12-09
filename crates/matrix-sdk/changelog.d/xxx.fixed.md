The event cache now only subscribes the user to a thread automatically (MSC4306)
when they're mentioned in a reply in it, or a keyword matches. Its mention test
skipped the thread subscription push rules, so in a room on default push rules
any reply subscribed the user to its thread, even after they unsubscribed from
it. It also counted the thread root and events that relate to a reply, like a
poll end, which the server rejects as the cause of an automatic subscription.

The push actions computed by sliding sync now check the user's thread
subscriptions (MSC4306), when the client enabled thread subscriptions and the
sliding sync keeps them up to date (MSC4308), once it's done catching up on
them.
