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

A sliding sync that shares its position (`SlidingSyncBuilder::share_pos`) now
starts a new connection when the thread subscriptions extension (MSC4308) is on
but was off for the saved position, since only a new connection gets the
subscriptions made before the extension was on.

When the event cache already has an event the send queue just sent, e.g. from a
sync that came before the send finished, or for a resend the homeserver answered
with the original event, the send queue no longer replaces it with its own copy,
which moved it to the end of the room's timeline with the time of the send.

Cloudflare's 521, 522, 523 and 524 errors, which say the homeserver behind it is
down, unreachable or timed out, are retried again like a 502 or 504, instead of
failing the request and making the send queue wedge the event being sent.

A profile update the user sent, i.e. a member event that only changes their
display name or avatar, no longer counts as an implicit read receipt, since it
goes out to every room they're in at once and marked all of them as read.

When a server returns an HTML error page or another non-JSON response, the
HTTP client now logs the status code without dumping the response body on
each retry and on the final failure.
