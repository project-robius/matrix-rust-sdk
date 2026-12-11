Add `with_transaction_id` to the futures returned by `RoomSendQueue::send` and
`RoomSendQueue::send_raw`, to queue an event under a transaction id the caller
saved, e.g. to queue a message again after the app was killed. The homeserver
answers a resend from the same device with the original event, but only while
it remembers the transaction id (24 hours on Synapse), so a later resend posts
the event again.

Add `event_cache::is_implicit_read_receipt`, which says whether an event counts
as an implicit read receipt from a user, i.e. one they sent that isn't a
profile update.
