// Copyright 2026 The Matrix.org Foundation C.I.C.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! # Client-side read receipts computation
//!
//! While Matrix servers have the ability to provide basic information about the
//! unread status of rooms, via [`crate::sync::UnreadNotificationsCount`], it's
//! not reliable for encrypted rooms. Indeed, the server doesn't have access to
//! the content of encrypted events, so it can only makes guesses when
//! estimating unread and highlight counts.
//!
//! Instead, this module provides facilities to compute the number of unread
//! messages, unread notifications (based on the push rules) and unread
//! highlights in a room. More precisely, instead of speaking about room, we
//! will speak about _timeline_ as in _collection of events handled by a cache_
//! like [`RoomEventCache`] or [`ThreadEventCache`].
//!
//! Counting unread messages is performed by looking at the latest receipt of
//! the current user, and inferring which events are following it, according to
//! the sync ordering.
//!
//! For notifications and highlights to be precisely accounted for, we also need
//! to pay attention to the user's notification settings. Fortunately, this is
//! also something we need for notifications, so we can reuse this code.
//!
//! Of course, not all events are created equal, and some are less interesting
//! than others, and shouldn't cause a room to be marked unread. This module's
//! [`marks_as_unread`] function shows the opinionated set of rules that will
//! filter out uninterested events.
//!
//! The only `pub(crate)` method in that module is [`compute_unread_counts`],
//! which updates the [`RoomInfo`] in place according to the new counts.
//!
//! ## Implementation details: How to get the latest receipt?
//!
//! ### Preliminary context
//!
//! We reuse a room event cache's linked chunk, and iterate over the events that
//! are stored in memory.
//!
//! ### How-to
//!
//! When we call [`compute_unread_counts`], that's for one of two reasons (and
//! maybe both at once, or maybe none at all):
//!
//! - we received a new receipt,
//! - new events came in.
//!
//! A read receipt is considered _active_ if it's been received from sync
//! *and* it matches a known event in the in-memory linked chunk.
//!
//! The *latest active* receipt is the one that's active, with the latest order
//! (according to the event cache ordering, aka its position in the linked
//! chunk).
//!
//! The problem of keeping a precise read count is thus equivalent to finding
//! the latest active receipt, and counting interesting events after it.
//!
//! When we need to recompute the unread counts, we go through all the linked
//! chunk's events to select a "better" active receipt, using the following
//! rules:
//!
//! - an event we sent counts as a read receipt (it's called the implicit read
//!   receipt in the spec), unless it's a profile update,
//! - an event which is referenced in the read receipt event content (either a
//!   private or a public read receipt, of type unthreaded or main, to keep
//!   maximal compatibility with thread-unaware clients),
//! - a previously stashed read receipt we've received from a read receipt event
//!   content, but for which we couldn't find the corresponding event. It's
//!   possible that a read receipt is received before the corresponding event
//!   (think about limited sync response).
//!
//! The read receipt that wins is always the one that points to the most recent
//! event in the linked chunk ordering. In other words, the receipt type (as
//! described above) doesn't matter; it's the relative position in the linked
//! chunk ordering which does.
//!
//! Once we have a new *better active receipt*, we'll save it in the
//! [`ReadReceipts`] data (stored in [`RoomInfo`]), and we'll compute the
//! counts, starting from the event the better active receipt was referring to.
//!
//! If we *don't* have a better active receipt, that means that all the events
//! received in that batch aren't referred to by a known read receipt, _and_ we
//! didn't get a new better receipt that matched known events. In that case, we
//! can just consider that all the events are new, and count them as such.
//!
//! ### Unread events that aren't loaded
//!
//! The counts only go through the loaded events. While the last read event isn't
//! one of them, the unread mentions and the messages that notify the user are
//! remembered from when they were loaded (see [`list_unloaded_events`]).
//!
//! ### Changed push rules
//!
//! An event keeps the push actions that it had when it came in. If the user
//! changes their push rules, [`EventCache::recheck_notifying_messages`] marks
//! the unread messages that wouldn't notify them anymore (see
//! [`set_still_notifies`]).
//!
//! ### Ignored users
//!
//! The homeserver doesn't return the events of ignored users. If the latest
//! active receipt is on one of those, it moves to the closest event before it:
//! either while that event is still in the store (see
//! [`leave_out_ignored_users`]), or once the older events are loaded, by the
//! time when it was sent (see [`find_receipt_before`]). A newer receipt whose
//! event we never got is treated the same way, by the time of the receipt.
//!
//! [`RoomInfo`]: crate::RoomInfo
//! [`EventCache::recheck_notifying_messages`]: super::super::EventCache::recheck_notifying_messages
//! [`RoomEventCache`]: super::room::RoomEventCache
//! [`ThreadEventCache`]: super::thread::ThreadEventCache

use std::{
    cmp::{Reverse, max},
    collections::{BTreeMap, HashMap, HashSet},
    iter::once,
    mem::take,
    ops::{ControlFlow, Deref, DerefMut},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use matrix_sdk_base::{
    RoomInfoNotableUpdateReasons, ThreadingSupport,
    event_cache::{
        Gap,
        store::{DEFAULT_CHUNK_CAPACITY, EventCacheStoreLockGuard},
    },
    linked_chunk::{Chunk, ChunkContent, ChunkIdentifier, LinkedChunkId, RawChunk},
    read_receipts::{LatestReadReceipt, MAX_NOTIFYING_MESSAGES, ReadReceipts, UnreadThreadMention},
    serde_helpers::extract_relation,
    store::DynStateStore,
};
use matrix_sdk_common::{
    BoxFuture, deserialized_responses::TimelineEvent, ring_buffer::RingBuffer,
    serde_helpers::extract_thread_root,
};
use ruma::{
    EventId, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
    api::{client::state::get_state_event_for_key, error::ErrorKind},
    events::{
        AnySyncStateEvent, AnySyncTimelineEvent, MessageLikeEventType, StateEventType,
        SyncStateEvent,
        fully_read::FullyReadEventContent,
        receipt::{
            Receipt, ReceiptEventContent, ReceiptThread, ReceiptType, Receipts, UserReceipts,
        },
        relation::RelationType,
        room::member::MembershipChange,
    },
    push::{Action, Tweak},
    serde::Raw,
};
use serde::de::IgnoredAny;
use tracing::{debug, instrument, trace, warn};

use super::{
    super::{
        Result,
        back_pagination_queue::{
            BATCH_SIZE, BackPaginationLimit, BackPaginationQueue, BackPaginationRequest, Priority,
        },
    },
    event_linked_chunk::EventLinkedChunk,
};
use crate::{Room, client::WeakClient, room::WeakRoom};

/// Number of paginations allowed per read-receipt request: the safety net for a
/// receipt target that never surfaces.
const READ_RECEIPT_MAX_BATCHES: usize = 20;

/// Enqueue a fire-and-forget, batch-capped back-pagination for a room whose
/// unread counts need older events than the loaded ones.
///
/// It stops once `needs_older_events` is false, which every update of the
/// counts sets. It can't just look for specific events, since the queue merges
/// requests for the same room, so the ones that a newer request is after would
/// be lost.
pub(super) fn paginate_for_read_receipt(
    queue: &BackPaginationQueue,
    weak_room: &WeakRoom,
    needs_older_events: Arc<AtomicBool>,
) {
    let room_id = weak_room.room_id();
    debug!(%room_id, "started backfill request for read receipts");

    let is_needed = {
        let weak_room = weak_room.clone();

        move || -> BoxFuture<'static, bool> {
            let weak_room = weak_room.clone();
            let needs_older_events = needs_older_events.clone();

            Box::pin(async move {
                // Before we go back, make sure that there's an event to find. The timeline
                // may have been cleared since the last time.
                if needs_older_events.load(Ordering::Relaxed) {
                    check_latest_receipts(weak_room).await;
                }

                needs_older_events.load(Ordering::Relaxed)
            })
        }
    };

    let request = BackPaginationRequest {
        room_id: room_id.to_owned(),
        priority: Priority::Normal,
        is_needed: Some(Box::new(is_needed)),
        stop: Box::new(|_| ControlFlow::Continue(())),
        batch_size: BATCH_SIZE,
        // A receipt target that never surfaces mustn't reload the whole stored
        // history in memory.
        limit: BackPaginationLimit::StoreAndNetwork(READ_RECEIPT_MAX_BATCHES),
    };

    match queue.enqueue(request) {
        // Fire-and-forget: nobody awaits the result, so detach the handle to
        // let the request run to completion instead of cancelling it on drop.
        Ok(handle) => handle.detach(),
        Err(err) => warn!(%room_id, "couldn't enqueue a read-receipt backfill request: {err}"),
    }
}

/// Ask the homeserver for the events that the room's latest receipts are on, if
/// we don't know whether it returns those.
///
/// See [`RoomEventCacheState::is_receipt_available`].
///
/// [`RoomEventCacheState::is_receipt_available`]: super::room::RoomEventCacheState::is_receipt_available
async fn check_latest_receipts(weak_room: WeakRoom) {
    let Some(room) = weak_room.get() else { return };
    let ReadReceipts { latest_active, latest_pending, .. } = room.read_receipts();

    let client = room.client();
    let Some(event_cache) = client.event_cache() else { return };
    let Ok((room_event_cache, _drop_handles)) = event_cache.room(room.room_id()).await else {
        return;
    };

    for receipt in [latest_active, latest_pending].into_iter().flatten() {
        let event_id = &receipt.event_id;

        // Ask again if the timeline was cleared in the meantime, e.g. because the user
        // ignores someone now, since the answer may be outdated then.
        while let Ok(reset_count) = room_event_cache.reset_count().await
            && room_event_cache.is_receipt_available(&receipt).await.is_none()
        {
            let is_available = match room.load_or_fetch_event(event_id, None).await {
                Ok(_) => true,
                Err(err)
                    if matches!(
                        err.client_api_error_kind(),
                        Some(ErrorKind::NotFound | ErrorKind::Forbidden)
                    ) =>
                {
                    false
                }
                Err(err) => {
                    // The next back-pagination tries this again.
                    debug!(room_id = %room.room_id(), "Failed to fetch a receipt's event: {err}");
                    return;
                }
            };

            if let Err(err) =
                room_event_cache.set_checked_receipt(event_id, is_available, reset_count).await
            {
                warn!(room_id = %room.room_id(), "Failed to update the read receipts: {err}");
                return;
            }
        }
    }
}

/// Get a receipt on the newest loaded event that was sent before the given
/// time, or `None` if there may be a newer one that isn't loaded yet.
fn find_receipt_before<T>(
    linked_chunk: &EventLinkedChunk,
    event_filter: &T,
    time: MilliSecondsSinceUnixEpoch,
) -> Option<LatestReadReceipt>
where
    T: EventFilter,
{
    let receipt = linked_chunk
        .revents()
        .map(|(_pos, event)| event)
        .filter(|event| event_filter.filter(event))
        .filter(|event| event.timestamp().is_some_and(|sent_at| sent_at <= time))
        .find_map(receipt_on)?;

    (!has_gap_after(linked_chunk, &receipt.event_id)).then_some(receipt)
}

/// Create a receipt on the given event.
fn receipt_on(event: &TimelineEvent) -> Option<LatestReadReceipt> {
    let event_id = event.event_id()?.to_owned();

    Some(LatestReadReceipt { event_id, sender: event.sender(), time: event.timestamp() })
}

/// Update a room's read receipts and unread counts right before the events of
/// newly ignored users are removed from the store, since the homeserver won't
/// return those again.
///
/// If the latest active receipt is on such an event, it's moved to the closest
/// one before it that remains, and the unread counts leave out the others.
pub(in super::super) async fn leave_out_ignored_users(
    room: &Room,
    store: &EventCacheStoreLockGuard,
    newly_ignored_users: &HashSet<OwnedUserId>,
) -> crate::Result<LeaveOutOutcome> {
    let room_id = room.room_id();
    let prev_read_receipts = room.read_receipts();
    let mut read_receipts = prev_read_receipts.clone();

    let is_ignored = |event: &TimelineEvent| is_from_ignored_user(event, newly_ignored_users);
    let is_stored_and_ignored = async |event_id: &EventId| -> crate::Result<bool> {
        Ok(store.find_event(room_id, event_id).await?.is_some_and(|event| is_ignored(&event)))
    };

    let receipt_event_id =
        read_receipts.latest_active.as_ref().map(|receipt| receipt.event_id.clone());
    let receipt_event = match &receipt_event_id {
        Some(event_id) => store.find_event(room_id, event_id).await?,
        None => None,
    };
    let is_receipt_ignored = receipt_event.as_ref().is_some_and(is_ignored);
    let mut is_missing_events = receipt_event_id.is_some() && receipt_event.is_none();

    if is_receipt_ignored || read_receipts.num_unread > 0 || read_receipts.num_notifications > 0 {
        let with_threading_support = matches!(
            room.client().base_client().threading_support,
            ThreadingSupport::Enabled { .. }
        );

        // What the ignored events contribute to the unread counts, and what the others
        // do.
        let mut ignored = ReadReceipts {
            seen_mentions: read_receipts.seen_mentions.clone(),
            ..Default::default()
        };
        let mut remaining = ignored.clone();
        let mut counted = Counted::default();
        let mut counted_remaining = Counted::default();
        let mut is_unread = true;

        let linked_chunk_id = LinkedChunkId::Room(room_id);
        let (mut chunk, _) = store.load_last_chunk(linked_chunk_id).await?;

        // Go through the events from the newest to the oldest one.
        'chunks: while let Some(RawChunk { content, identifier, .. }) = chunk {
            let events = match content {
                ChunkContent::Items(events) => events,
                // The closest event that remains may be in the gap.
                ChunkContent::Gap(_) if !is_unread => break,
                ChunkContent::Gap(_) => vec![],
            };

            for event in events.iter().rev() {
                if let Some(receipt_event_id) = &receipt_event_id
                    && event.event_id() == Some(receipt_event_id)
                {
                    is_unread = false;

                    if !is_receipt_ignored {
                        break 'chunks;
                    }
                }

                if with_threading_support && is_in_thread(event, store, room_id).await? {
                    continue;
                }

                // Sort all events up to the receipt, and look for one that isn't ignored from
                // there on.
                if is_unread {
                    let (read_receipts, counted) = if is_ignored(event) {
                        (&mut ignored, &mut counted)
                    } else {
                        (&mut remaining, &mut counted_remaining)
                    };
                    read_receipts.process_event_once(event, room.own_user_id(), counted);
                } else if !is_ignored(event)
                    && let Some(receipt) = receipt_on(event)
                {
                    read_receipts.replace_latest_active(receipt);
                    break 'chunks;
                }
            }

            chunk = store.load_previous_chunk(linked_chunk_id, identifier).await?;
        }

        read_receipts.num_unread = read_receipts.num_unread.saturating_sub(ignored.num_unread);
        read_receipts.num_notifications =
            read_receipts.num_notifications.saturating_sub(ignored.num_notifications);
        read_receipts.num_mentions =
            read_receipts.num_mentions.saturating_sub(ignored.num_mentions);
        read_receipts.mentions.retain(|event_id| !ignored.mentions.contains(event_id));

        // If there were too many to list all of them, older ones can take the place of
        // the ignored ones.
        let notifying_messages = &mut read_receipts.notifying_messages;
        notifying_messages.retain(|event_id| !ignored.notifying_messages.contains(event_id));
        for event_id in remaining.notifying_messages {
            if notifying_messages.len() < MAX_NOTIFYING_MESSAGES
                && !notifying_messages.contains(&event_id)
            {
                notifying_messages.push(event_id);
            }
        }

        is_missing_events = is_unread;
    }

    // A newer receipt may be on an ignored event that we never got.
    is_missing_events |= read_receipts.latest_pending.is_some();

    for mention in take(&mut read_receipts.thread_mentions) {
        let is_mention_ignored = match &mention.sender {
            Some(sender) => newly_ignored_users.contains(sender),
            // Mentions that older versions stored don't have this.
            None => is_stored_and_ignored(&mention.event_id).await?,
        };
        if !is_mention_ignored {
            read_receipts.thread_mentions.push(mention);
        }
    }

    // The fully read marker isn't always on the same event as the receipt.
    if let Some(event_id) = fully_read_event_id(room).await
        && is_stored_and_ignored(&event_id).await?
    {
        read_receipts.add_pending(event_id);
    }

    let has_changed = prev_read_receipts != read_receipts;

    if has_changed {
        room.update_and_save_room_info(|mut room_info| {
            room_info.set_read_receipts(read_receipts);
            (room_info, RoomInfoNotableUpdateReasons::READ_RECEIPT)
        })
        .await?;
    }

    Ok(LeaveOutOutcome { has_changed, is_missing_events })
}

/// The outcome of [`leave_out_ignored_users`] for a room.
pub(in super::super) struct LeaveOutOutcome {
    /// Whether the read receipts or the unread counts changed.
    pub has_changed: bool,

    /// Whether some of the unread events, or the last read one, weren't in the
    /// store. The unread counts may still include events of ignored users then.
    pub is_missing_events: bool,
}

/// Load the events that [`leave_out_ignored_users`] missed in these rooms from
/// the homeserver to recount the unread ones, unless none of the newly ignored
/// users was ever in the room.
///
/// This takes care of ignoring several users in a row, since the first one
/// already removes all events from the store.
pub(in super::super) async fn recount_without_ignored_users(
    client: WeakClient,
    room_ids: Vec<OwnedRoomId>,
    newly_ignored_users: HashSet<OwnedUserId>,
) {
    for room_id in room_ids {
        let Some(client) = client.get() else { return };
        let Some(room) = client.get_room(&room_id) else { continue };

        if was_ever_in_room(&room, &newly_ignored_users).await
            && let Some(event_cache) = client.event_cache()
            && let Ok((room_event_cache, _drop_handles)) = event_cache.room(&room_id).await
            && let Err(err) = room_event_cache.recount_unread_events().await
        {
            warn!(%room_id, "Failed to recount the unread events: {err}");
        }
    }
}

/// Is one of the users in the room, or was one of them in it before?
async fn was_ever_in_room(room: &Room, user_ids: &HashSet<OwnedUserId>) -> bool {
    /// Someone who ignores lots of users at once likely uses a block list, and
    /// each request is only for one user.
    const MAX_REQUESTS: usize = 5;

    let keys = user_ids.iter().map(|user_id| user_id.as_str()).collect::<Vec<_>>();

    if room
        .get_state_events_for_keys(StateEventType::RoomMember, &keys)
        .await
        .is_ok_and(|members| !members.is_empty())
    {
        return true;
    }

    // Syncs only return the members who sent the latest events. It's not worth a
    // request if there's nothing unread though.
    if room.are_members_synced()
        || room.num_unread_messages() == 0 && room.num_unread_notifications() == 0
    {
        return false;
    }

    for key in keys.into_iter().take(MAX_REQUESTS) {
        let request = get_state_event_for_key::v3::Request::new(
            room.room_id().to_owned(),
            StateEventType::RoomMember,
            key.to_owned(),
        );
        if room.client().send(request).await.is_ok() {
            return true;
        }
    }

    false
}

/// Get the event that the room's fully read marker is on.
pub(super) async fn fully_read_event_id(room: &Room) -> Option<OwnedEventId> {
    let marker = room.account_data_static::<FullyReadEventContent>().await.ok()??;

    Some(marker.deserialize().ok()?.content.event_id)
}

trait ReadReceiptsExt {
    /// Update the [`ReadReceipts`] unread counts according to the new event.
    #[cfg(test)]
    fn process_event(&mut self, event: &TimelineEvent, user_id: &UserId) {
        self.process_event_once(event, user_id, &mut Counted::default());
    }

    /// Update the [`ReadReceipts`] unread counts according to the new event.
    ///
    /// An event and its edits only count once, when the newest of them is
    /// processed: `counted` has the events that were counted already.
    fn process_event_once(
        &mut self,
        event: &TimelineEvent,
        user_id: &UserId,
        counted: &mut Counted,
    );

    fn reset(&mut self);

    /// Add what the previous counts had from events that aren't loaded
    /// (anymore), after all loaded events were counted.
    fn keep_unloaded(
        &mut self,
        prev: &ReadReceipts,
        linked_chunk: &EventLinkedChunk,
        counted: &Counted,
    );

    /// Try to find the event to which the receipt attaches to, and if found,
    /// will update the notification count in the room.
    ///
    /// `events` must be iterated from the most recent to the least recent
    /// event.
    fn find_and_process_events<'a>(
        &mut self,
        receipt_event_id: &EventId,
        user_id: &UserId,
        events: impl Iterator<Item = &'a TimelineEvent>,
    ) -> bool;
}

impl ReadReceiptsExt for ReadReceipts {
    #[inline(always)]
    fn process_event_once(
        &mut self,
        event: &TimelineEvent,
        user_id: &UserId,
        counted: &mut Counted,
    ) {
        let is_unread_message = marks_as_unread(event.raw(), user_id);

        if is_unread_message {
            self.num_unread += 1;
        }

        // A redacted event keeps the push actions it had when it arrived (e.g.
        // a "notify" for an undecryptable event), but once redacted
        // there's nothing left to be notified about.
        if is_redacted(event.raw()) {
            return;
        }

        if has_seen_mentions(&self.seen_mentions, event) {
            return;
        }

        let Some(actions) = event.push_actions() else {
            return;
        };

        if is_unread_message
            && still_notifies(actions)
            && self.notifying_messages.len() < MAX_NOTIFYING_MESSAGES
        {
            self.notifying_messages.extend(event.event_id().map(ToOwned::to_owned));
        }

        let has_notify = actions.iter().any(Action::should_notify);
        let has_mention = actions.iter().any(Action::is_highlight);

        if !has_notify && !has_mention {
            return;
        }

        // Each edit that adds a mention highlights, but it's still one message.
        let counted_event_id = counted_event_id(event);
        let is_first = |counted: &mut HashSet<OwnedEventId>| {
            counted_event_id.as_ref().is_none_or(|event_id| counted.insert(event_id.clone()))
        };

        if has_notify && is_first(&mut counted.notifications) {
            self.num_notifications += 1;
        }

        if has_mention && is_first(&mut counted.mentions) {
            self.num_mentions += 1;
            self.mentions.extend(event.event_id().map(ToOwned::to_owned));
        }
    }

    #[inline(always)]
    fn reset(&mut self) {
        self.num_unread = 0;
        self.num_notifications = 0;
        self.num_mentions = 0;
        self.mentions.clear();
        self.notifying_messages.clear();
    }

    fn keep_unloaded(
        &mut self,
        prev: &ReadReceipts,
        linked_chunk: &EventLinkedChunk,
        counted: &Counted,
    ) {
        // We only know how many there were, but not which ones, so there may be more.
        self.num_unread = max(self.num_unread, prev.num_unread);
        self.num_notifications = max(self.num_notifications, prev.num_notifications);

        for event_id in &prev.mentions {
            if linked_chunk.find_event(event_id).is_none()
                && !counted.mentions.contains(event_id)
                && !self.has_seen_mentions_in(event_id)
            {
                self.num_mentions += 1;
                self.mentions.push(event_id.clone());
            }
        }

        for event_id in &prev.notifying_messages {
            if self.notifying_messages.len() < MAX_NOTIFYING_MESSAGES
                && linked_chunk.find_event(event_id).is_none()
                && !self.has_seen_mentions_in(event_id)
            {
                self.notifying_messages.push(event_id.clone());
            }
        }
    }

    /// Try to find the event to which the receipt attaches to, and if found,
    /// will update the notification count in the room.
    ///
    /// `events` must be iterated from the most recent to the least recent
    /// event, so that only the events after the receipt are visited.
    #[instrument(skip_all)]
    fn find_and_process_events<'a>(
        &mut self,
        receipt_event_id: &EventId,
        user_id: &UserId,
        events: impl Iterator<Item = &'a TimelineEvent>,
    ) -> bool {
        // Keep the previous counts, in case the receipt event isn't found.
        let (num_unread, num_notifications, num_mentions, mentions, notifying_messages) = (
            self.num_unread,
            self.num_notifications,
            self.num_mentions,
            take(&mut self.mentions),
            take(&mut self.notifying_messages),
        );

        self.reset();

        let mut counted = Counted::default();

        for event in events {
            // Sliding sync sometimes sends the same event multiple times, so it
            // can be at the beginning and end of a batch, for instance. In that
            // case, only the events after the most recent occurrence of the
            // event matching the receipt must be counted: since we're iterating
            // backwards, it's the first one we see.
            if event.event_id() == Some(receipt_event_id) {
                trace!("Found the event the receipt was referring to! Stopping the count.");
                return true;
            }

            self.process_event_once(event, user_id, &mut counted);
        }

        // The receipt event hasn't been found: restore the previous counts.
        self.num_unread = num_unread;
        self.num_notifications = num_notifications;
        self.num_mentions = num_mentions;
        self.mentions = mentions;
        self.notifying_messages = notifying_messages;

        false
    }
}

/// The events that were counted already as notifications and as mentions,
/// which their edits don't count again.
#[derive(Default)]
struct Counted {
    notifications: HashSet<OwnedEventId>,
    mentions: HashSet<OwnedEventId>,
}

/// A trait to filter events from a [`LinkedChunk`] that will be consumed by
/// this module.
pub trait EventFilter {
    /// Room ID of the room containing all the events.
    fn room_id(&self) -> &RoomId;

    /// Decide whether an event is a candidate for a read receipt.
    fn filter(&self, event: &TimelineEvent) -> bool;

    /// Check whether a given [`ReceiptThread`] is valid, i.e. matches our
    /// expectation of possible `ReceiptThread` for `Self`.
    fn receipt_thread_matches(&self, receipt_thread: &ReceiptThread) -> bool;

    /// Find the receipt event for a specific user in the store.
    async fn stored_receipt_event_for_user(
        &self,
        user_id: &UserId,
        receipt_type: ReceiptType,
    ) -> Option<(OwnedEventId, Receipt)>;
}

/// Type to filter room events that are candidates for read receipts.
pub struct RoomReadReceiptEventFilter<'cache> {
    /// The room ID.
    room_id: &'cache RoomId,

    /// Whether thread support is enabled.
    with_threading_support: bool,

    /// The thread root of each in-thread event that we go through, or that one
    /// of those relates to, if thread support is enabled.
    thread_roots: HashMap<OwnedEventId, OwnedEventId>,

    /// The user's own edits and reactions for events that we don't know. Any of
    /// them may be in a thread, so they can't act as a receipt for the room.
    unplaced_own_events: HashSet<OwnedEventId>,

    /// The state store to access stored receipt events.
    state_store: &'cache DynStateStore,
}

impl<'cache> RoomReadReceiptEventFilter<'cache> {
    /// Construct a new [`RoomReadReceiptEventFilter`] for the events of the
    /// in-memory linked chunk, plus the given `unloaded_events`.
    pub async fn new(
        room_event_cache_state: &'cache super::room::RoomEventCacheState,
        state_store: &'cache DynStateStore,
        store: &EventCacheStoreLockGuard,
        unloaded_events: &[TimelineEvent],
    ) -> Self {
        let room_id = &*room_event_cache_state.room_id;
        let user_id = &room_event_cache_state.own_user_id;
        let linked_chunk = room_event_cache_state.room_linked_chunk();
        let with_threading_support = room_event_cache_state.enabled_thread_support;
        let mut thread_roots = HashMap::new();
        let mut unplaced_own_events = HashSet::new();

        if with_threading_support {
            let events = || linked_chunk.events().map(|(_pos, event)| event).chain(unloaded_events);

            thread_roots.extend(events().filter_map(|event| {
                Some((event.event_id()?.to_owned(), extract_thread_root(event.raw())?))
            }));

            // An edit or a reaction may relate to an event that isn't loaded.
            // Only look for the ones that can change the counts or act as a
            // receipt.
            let unloaded_relations = events()
                .filter(|event| is_mention(event) || event.sender().as_ref() == Some(user_id))
                .filter_map(|event| {
                    let (rel_type, related_event_id) = extract_relation(event.raw())?;
                    (rel_type != RelationType::Thread
                        && linked_chunk.find_event(&related_event_id).is_none())
                    .then_some((
                        event.event_id()?.to_owned(),
                        event.sender().as_ref() == Some(user_id),
                        related_event_id,
                    ))
                })
                .collect::<Vec<_>>();

            for (event_id, is_own, related_event_id) in unloaded_relations {
                if let Ok(Some(related_event)) = store.find_event(room_id, &related_event_id).await
                {
                    if let Some(thread_root) = extract_thread_root(related_event.raw()) {
                        thread_roots.insert(related_event_id, thread_root);
                    }
                } else if is_own {
                    unplaced_own_events.insert(event_id);
                }
            }
        }

        Self { room_id, with_threading_support, thread_roots, unplaced_own_events, state_store }
    }

    /// Get the root of the thread that one of the events is in.
    fn thread_root(&self, event: &TimelineEvent) -> Option<OwnedEventId> {
        // An event relating to an in-thread event, like an edit of a thread
        // reply, belongs to that thread too, as it does in the timeline and in
        // the thread event caches. Otherwise it would count as unread in the
        // room, after any read receipt that the main timeline can send.
        extract_thread_root(event.raw()).or_else(|| {
            let (_rel_type, related_event_id) = extract_relation(event.raw())?;
            self.thread_roots.get(&related_event_id).cloned()
        })
    }
}

impl<'cache> EventFilter for RoomReadReceiptEventFilter<'cache> {
    fn room_id(&self) -> &RoomId {
        self.room_id
    }

    fn filter(&self, event: &TimelineEvent) -> bool {
        // This type is built from a `RoomEventCacheState`. The room event cache
        // contains all events, including in-thread events. We need to filter
        // them!
        !self.with_threading_support
            || self.thread_root(event).is_none()
                && event
                    .event_id()
                    .is_none_or(|event_id| !self.unplaced_own_events.contains(event_id))
    }

    fn receipt_thread_matches(&self, receipt_thread: &ReceiptThread) -> bool {
        matches!(receipt_thread, ReceiptThread::Unthreaded | ReceiptThread::Main)
    }

    async fn stored_receipt_event_for_user(
        &self,
        user_id: &UserId,
        receipt_type: ReceiptType,
    ) -> Option<(OwnedEventId, Receipt)> {
        // We want to prioritize an `Unthreaded` receipt over a `Main`-threaded
        // one, for better compatibility with thread-unaware clients.
        for receipt_thread in [ReceiptThread::Unthreaded, ReceiptThread::Main] {
            let receipt_event = self
                .state_store
                .get_user_room_receipt_event(
                    self.room_id,
                    receipt_type.clone(),
                    &receipt_thread,
                    user_id,
                )
                .await
                .ok()
                .flatten();

            if receipt_event.is_some() {
                return receipt_event;
            }
        }

        None
    }
}

/// Type to filter in-thread events that are candidates for read receipts.
pub struct ThreadReadReceiptEventFilter<'cache> {
    room_id: &'cache RoomId,
    thread_id: &'cache EventId,
    state_store: &'cache DynStateStore,
}

impl<'cache> ThreadReadReceiptEventFilter<'cache> {
    /// Construct a new [`ReadReceiptsForThread`].
    pub fn new(
        thread_event_cache_state: &'cache super::thread::ThreadEventCacheState,
        state_store: &'cache DynStateStore,
    ) -> Self {
        Self {
            room_id: &thread_event_cache_state.room_id,
            thread_id: &thread_event_cache_state.thread_id,
            state_store,
        }
    }
}

impl<'cache> EventFilter for ThreadReadReceiptEventFilter<'cache> {
    fn room_id(&self) -> &RoomId {
        self.room_id
    }

    fn filter(&self, _event: &TimelineEvent) -> bool {
        // This type is built from a `ThreadEventCacheState`. The thread event
        // cache contains all in-thread events for this particular thread. No
        // need to filter them.
        true
    }

    fn receipt_thread_matches(&self, receipt_thread: &ReceiptThread) -> bool {
        matches!(
            receipt_thread,
            ReceiptThread::Thread(thread_id) if self.thread_id == thread_id
        )
    }

    async fn stored_receipt_event_for_user(
        &self,
        user_id: &UserId,
        receipt_type: ReceiptType,
    ) -> Option<(OwnedEventId, Receipt)> {
        self.state_store
            .get_user_room_receipt_event(
                self.room_id,
                receipt_type,
                &ReceiptThread::Thread(self.thread_id.to_owned()),
                user_id,
            )
            .await
            .ok()
            .flatten()
    }
}

/// The receipt types we look for, in order of priority (the first ones are more
/// likely to be ahead in the timeline, so we look for them first).
const ALL_RECEIPT_TYPES: [ReceiptType; 2] = [ReceiptType::ReadPrivate, ReceiptType::Read];

/// Get the user's own receipts from a receipt event.
fn own_receipts<'a, T>(
    receipt_event: &'a ReceiptEventContent,
    user_id: &'a UserId,
    event_filter: &'a T,
) -> impl Iterator<Item = (&'a OwnedEventId, &'a Receipt)>
where
    T: EventFilter,
{
    receipt_event.0.iter().flat_map(move |(event_id, receipts)| {
        ALL_RECEIPT_TYPES
            .into_iter()
            .filter_map(move |ty| receipts.get(&ty)?.get(user_id))
            .filter(|receipt| event_filter.receipt_thread_matches(&receipt.thread))
            .map(move |receipt| (event_id, receipt))
    })
}

/// Return a new better (i.e. more recent) receipt based on a search of the
/// linked chunk.
///
/// A receipt is selected if:
///
/// - it's an implicit read receipt (i.e. an event we've sent),
/// - it's holding onto a new read receipt we've just received,
/// - it was a pending receipt for which we found the event now.
///
/// If a pending receipt is on an event that the filter leaves out, i.e. an
/// in-thread event for a room, then the last event before it is selected.
///
/// A receipt returned in this function **must** point to an event that is in
/// the linked chunk.
fn select_best_receipt<T>(
    user_id: &UserId,
    linked_chunk: &EventLinkedChunk,
    event_filter: &T,
    pending_receipts: &mut RingBuffer<OwnedEventId>,
    new_receipt_event: Option<&ReceiptEventContent>,
    latest_active: Option<&EventId>,
) -> Option<OwnedEventId>
where
    T: EventFilter,
{
    // If we had a new receipt event, add the receipts it contains to the
    // pending receipts list. We'll try to chase them later.
    if let Some(receipt_event) = new_receipt_event {
        for (event_id, _receipt) in own_receipts(receipt_event, user_id, event_filter) {
            trace!(%event_id, "found new receipt (added to pending)");
            pending_receipts.push(event_id.clone());
        }
    }

    // This loop folds two actions at once:
    //
    // - try to find the most recent receipt, by looking at the events in
    //   reverse order (i.e. from the most recent to the least recent),
    // - try to match stashed receipts against known events in the linked chunk,
    //   so as to shrink the stash of pending receipts.
    //
    // We can early exit out of this loop, as soon as there's no more work to
    // do, i.e., we've found a better receipt, _and_ there's no more pending
    // receipt to try to match against events in the linked chunk.

    let mut receipt = None;

    // A client without thread support can put its (unthreaded) receipt on an
    // in-thread event, which also covers the older events in the room.
    let mut covering_event_ids = Vec::new();
    let mut is_covered = false;

    for (event, event_id) in
        linked_chunk.revents().filter_map(|(_pos, event)| Some((event, event.event_id()?)))
    {
        if !event_filter.filter(event) {
            if latest_active == Some(event_id)
                || pending_receipts.iter().any(|pending| *pending == event_id)
            {
                covering_event_ids.push(event_id);
            }
            continue;
        }

        if receipt.is_none() {
            if !covering_event_ids.is_empty() {
                trace!(covered = %event_id, "an unthreaded receipt covers this; stopping search");
                receipt = Some(event_id.to_owned());
                is_covered = true;
            }
            // Try to see if the latest active receipt is still the most recent
            // receipt.
            else if latest_active == Some(event_id) {
                // The latest active receipt is still the most recent receipt,
                // so keep it.
                trace!(active = %event_id, "the latest active receipt is still the most recent; stopping search");
                receipt = Some(event_id.to_owned());
            }
            // Try to find an implicit read receipt (i.e. an event sent by the
            // current user).
            else if is_implicit_read_receipt(event, user_id) {
                trace!(implicit = %event_id, "found an implicit receipt; stopping search");
                receipt = Some(event_id.to_owned());
            }
        }

        // Early exit condition (see the comment above): we've already found a
        // most recent receipt, and there's no other pending receipts to match
        // against known events.
        if receipt.is_some() && pending_receipts.is_empty() {
            trace!("exiting loop; found a better receipt, and no more pending receipt to match");
            break;
        }

        // Try to match pending receipts to events known in the linked chunk. If
        // we haven't found any receipt yet, the first matched pending receipt
        // is a better one!
        pending_receipts.retain(|pending| {
            if *pending == event_id {
                if receipt.is_none() {
                    trace!(pending = %event_id, "found a pending receipt; stopping search");
                    receipt = Some(event_id.to_owned());
                } else {
                    trace!(%event_id, "discarding a pending receipt that wasn't selected");
                }

                // Don't keep the pending receipt in the pending list: we've
                // already identified a better, more recent receipt at this
                // point (found == Some).
                false
            } else {
                // Keep the receipt, in case the associated event shows up
                // later.
                true
            }
        });
    }

    if receipt.is_some() {
        pending_receipts.retain(|pending| !covering_event_ids.contains(&pending.as_ref()));
    }

    // Keep the latest one until there's a better receipt, since it may cover
    // more events later on: the ones in a gap, or an edit that's no longer in a
    // thread since the edited message was redacted.
    if is_covered {
        pending_receipts.push(covering_event_ids[0].to_owned());
    }

    receipt
}

/// Try to find extra read receipts that were in the store but never saved in
/// the [`ReadReceipts`] data structure.
///
/// Doesn't return a `Result`, because this is entirely optional; if the store
/// fails to load these receipts, the worst that can happen is incorrect unread
/// counts until the next receipt event is received from sync.
async fn try_find_stored_receipts<T>(
    user_id: &UserId,
    event_filter: &T,
    read_receipts: &mut ReadReceipts,
) where
    T: EventFilter,
{
    for receipt_type in ALL_RECEIPT_TYPES {
        if let Some((event_id, receipt)) =
            event_filter.stored_receipt_event_for_user(user_id, receipt_type).await
        {
            trace!(%event_id, "Found a dormant receipt in the store");

            match &mut read_receipts.latest_active {
                None => {
                    read_receipts.latest_active =
                        Some(LatestReadReceipt { event_id, sender: None, time: receipt.ts });
                }
                Some(latest_active) if latest_active.event_id == event_id => {
                    latest_active.time = latest_active.time.or(receipt.ts);
                }
                // This loop has already flagged a read receipt as the new
                // `latest_active`. Extra read receipts can go to the pending
                // receipts list, as they're lower priority, by the
                // implementation notes above.
                Some(_) => {
                    read_receipts.update_latest_pending(&event_id, receipt.ts);
                    read_receipts.add_pending(event_id);
                }
            }
        }
    }
}

/// Given a set of events coming from sync, for a _timeline_, update the
/// [`ReadReceipts`]'s counts of unread messages, notifications and highlights'
/// in place.
///
/// Returns whether they need older events than the loaded ones.
///
/// `is_receipt_available` tells whether the homeserver returns the event that a
/// receipt is on, or `None` if we don't know that yet.
///
/// See this module's documentation for more information.
#[instrument(skip_all, fields(room_id = %event_filter.room_id()))]
pub(crate) async fn compute_unread_counts<T>(
    user_id: &UserId,
    receipt_event: Option<&ReceiptEventContent>,
    linked_chunk: &EventLinkedChunk,
    event_filter: &T,
    is_receipt_available: impl Fn(&LatestReadReceipt) -> Option<bool>,
    read_receipts: &mut ReadReceipts,
) -> bool
where
    T: EventFilter,
{
    debug!(?read_receipts, "Starting");

    // If we don't have a latest active receipt for this timeline, try to reload
    // one from the state store into the `ReadReceipts`. That also has the time of
    // the one that we have, which older versions didn't save.
    if read_receipts.latest_active.as_ref().is_none_or(|receipt| receipt.time.is_none()) {
        try_find_stored_receipts(user_id, event_filter, read_receipts).await;
    }

    for (event_id, receipt) in receipt_event
        .into_iter()
        .flat_map(|receipt_event| own_receipts(receipt_event, user_id, event_filter))
    {
        read_receipts.update_latest_pending(event_id, receipt.ts);
    }

    // If its event isn't loaded, that's usually older than the loaded ones. But if
    // the homeserver doesn't return it, we can only go by the time.
    let mut min_time = None;

    if let Some(latest_active) = &read_receipts.latest_active
        && let Some(time) = latest_active.time
        && linked_chunk.find_event(&latest_active.event_id).is_none()
    {
        let is_available = is_receipt_available(latest_active);

        if is_available == Some(false)
            && let Some(receipt) = find_receipt_before(linked_chunk, event_filter, time)
        {
            read_receipts.replace_latest_active(receipt);
        } else if is_available != Some(true) {
            min_time = Some(time);
        }
    }

    // The same goes for a newer receipt whose event we never got.
    if let Some(latest_pending) = &read_receipts.latest_pending
        && let Some(time) = latest_pending.time
        && linked_chunk.find_event(&latest_pending.event_id).is_none()
        && is_receipt_available(latest_pending) == Some(false)
        && let Some(receipt) = find_receipt_before(linked_chunk, event_filter, time)
    {
        // This is selected below, unless there's an even better one.
        read_receipts.add_pending(receipt.event_id);
        read_receipts.latest_pending = None;
    }

    let better_receipt = select_best_receipt(
        user_id,
        linked_chunk,
        event_filter,
        &mut read_receipts.pending,
        receipt_event,
        read_receipts.latest_active.as_ref().map(|latest_active| latest_active.event_id.as_ref()),
    );

    let better_receipt = better_receipt.filter(|event_id| {
        let is_better = min_time.is_none_or(|min_time| {
            linked_chunk
                .find_event(event_id)
                .is_some_and(|(_pos, event)| event.timestamp() >= Some(min_time))
        });

        // It may still be better once we know more about the latest active one.
        if !is_better {
            read_receipts.add_pending(event_id.clone());
        }

        is_better
    });

    if let Some(event_id) = &better_receipt {
        // We've found the id of an event to which the receipt attaches. The
        // associated event may either come from the new batch of events
        // associated to this sync, or it may live in the past timeline events
        // we know about.

        // First, save the event id as the latest one that has a read receipt.
        trace!(%event_id, "Saving a new active read receipt");
        read_receipts.latest_active =
            linked_chunk.find_event(event_id).and_then(|(_pos, event)| receipt_on(&event));
        read_receipts.forget_outdated_latest_pending();
    }

    // Until we know whether the homeserver returns the event of a pending receipt,
    // we go by its time as well, but don't save the result as the latest active one.
    let unchecked_receipt = read_receipts.latest_pending.as_ref().filter(|receipt| {
        linked_chunk.find_event(&receipt.event_id).is_none()
            && is_receipt_available(receipt).is_none()
    });
    let is_unchecked = unchecked_receipt.is_some();
    let provisional_receipt = unchecked_receipt
        .and_then(|receipt| find_receipt_before(linked_chunk, event_filter, receipt.time?));

    if let Some(event_id) = provisional_receipt.map(|receipt| receipt.event_id).or(better_receipt) {
        // The event for the receipt is in the linked chunk, so we'll find it
        // and can count safely from here. Iterate backwards, so that only the
        // events after the receipt are visited, instead of the whole linked
        // chunk.
        read_receipts.find_and_process_events(
            &event_id,
            user_id,
            linked_chunk
                .revents()
                .filter_map(|(_pos, event)| event_filter.filter(event).then_some(event)),
        );

        debug!(?read_receipts, "after finding a better receipt");

        // If there's a gap after the receipt, the counts miss the events in it.
        return is_unchecked || has_gap_after(linked_chunk, &event_id);
    }

    // If we haven't returned at this point, it means we don't have any new
    // "active" read receipt. So either there was a previous one further in the
    // past, or none.
    //
    // In that case, the number of unreads is _at most_ the number of processed
    // events. Reset the number of unreads, and recount them all.
    let prev_read_receipts = read_receipts.clone();
    read_receipts.reset();

    let mut counted = Counted::default();

    for event in linked_chunk
        .revents()
        .filter_map(|(_pos, event)| event_filter.filter(event).then_some(event))
    {
        read_receipts.process_event_once(event, user_id, &mut counted);
    }

    // The events that were counted before may not be loaded anymore, e.g. because
    // the timeline was cleared. They're still unread, unless there's a newer receipt.
    if read_receipts.latest_pending.is_none() {
        read_receipts.keep_unloaded(&prev_read_receipts, linked_chunk, &counted);
    }

    debug!(?read_receipts, "no better receipt");

    // We haven't found a better receipt, but we haven't even found the latest
    // active receipt!
    true
}

/// List the unread mentions and notifying messages that aren't loaded.
///
/// [`compute_unread_counts`] only goes through the loaded events, so while the
/// last read one isn't among those, we rely on what `prev_read_receipts` listed.
/// This leaves out the events that were redacted since, or that the user has
/// seen or read, e.g. if they only read a part of the room on another device.
///
/// `unloaded_events` are stored events to go through as well.
pub(super) async fn list_unloaded_events(
    user_id: &UserId,
    linked_chunk: &EventLinkedChunk,
    unloaded_events: &[TimelineEvent],
    event_filter: &RoomReadReceiptEventFilter<'_>,
    store: &EventCacheStoreLockGuard,
    prev_read_receipts: &ReadReceipts,
    read_receipts: &mut ReadReceipts,
) -> Result<()> {
    let ReadReceipts { mentions: prev_mentions, notifying_messages: prev_messages, .. } =
        prev_read_receipts;

    if prev_mentions.is_empty() && prev_messages.is_empty() && unloaded_events.is_empty() {
        return Ok(());
    }

    let loaded_events = linked_chunk
        .events()
        .filter_map(|(_pos, event)| Some((event.event_id()?, event)))
        .collect::<HashMap<_, _>>();

    // All unread events are loaded if the last read one is.
    if let Some(receipt) = &read_receipts.latest_active
        && loaded_events.contains_key(&*receipt.event_id)
    {
        return Ok(());
    }

    let ReadReceipts {
        mentions,
        notifying_messages,
        seen_mentions,
        latest_active,
        pending,
        latest_pending,
        ..
    } = read_receipts;

    // Start over with the loaded events, which are all newer.
    mentions.retain(|event_id| loaded_events.contains_key(&**event_id));
    notifying_messages.retain(|event_id| loaded_events.contains_key(&**event_id));

    let prev_event_ids = prev_mentions
        .iter()
        .chain(prev_messages)
        .map(|event_id| &**event_id)
        .collect::<HashSet<_>>();
    let mut unloaded_event_ids = prev_event_ids
        .iter()
        .copied()
        .chain(unloaded_events.iter().filter_map(|event| event.event_id()))
        .filter(|event_id| !loaded_events.contains_key(event_id))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();

    // This gives the order of any stored event, even if it isn't loaded. The
    // receipts whose events aren't loaded are still pending.
    let receipt_event_ids = latest_active
        .iter()
        .map(|receipt| &receipt.event_id)
        .chain(pending.iter())
        .collect::<Vec<_>>();
    let event_ids = unloaded_event_ids
        .iter()
        .copied()
        .chain(receipt_event_ids.iter().map(|event_id| &***event_id))
        .map(ToOwned::to_owned)
        .collect();
    let event_orders = store
        .filter_duplicated_events(LinkedChunkId::Room(event_filter.room_id), event_ids)
        .await?
        .into_iter()
        .filter_map(|(event_id, pos)| Some((event_id, linked_chunk.event_order(pos)?)))
        .collect::<HashMap<_, _>>();
    let last_read_order =
        receipt_event_ids.iter().filter_map(|event_id| event_orders.get(*event_id)).max();

    unloaded_event_ids.sort_by_key(|event_id| Reverse(event_orders.get(*event_id)));

    // If the store doesn't have a receipt's event, we can only go by the time. The
    // events that were listed before came after the latest active receipt.
    let time_if_not_stored = |receipt: &Option<LatestReadReceipt>| {
        receipt.as_ref().filter(|receipt| !event_orders.contains_key(&receipt.event_id))?.time
    };
    let read_until = time_if_not_stored(latest_pending);
    let read_until_if_new = max(read_until, time_if_not_stored(latest_active));

    // If the list was full, there may be other messages that are older than all of
    // the listed ones, but newer than one that we find here.
    let oldest_listed = (prev_messages.len() == MAX_NOTIFYING_MESSAGES)
        .then(|| prev_messages.last())
        .flatten()
        .map(|event_id| (loaded_events.contains_key(&**event_id), event_orders.get(event_id)));
    let is_newer_than_unlisted = |order| {
        oldest_listed.is_none_or(|(is_loaded, oldest_order)| !is_loaded && order >= oldest_order)
    };

    // An event and its edits only count once.
    let mut counted_mentions = mentions
        .iter()
        .filter_map(|event_id| counted_event_id(loaded_events.get(&**event_id)?))
        .collect::<HashSet<_>>();

    for event_id in unloaded_event_ids {
        let order = event_orders.get(event_id);
        let is_new = !prev_event_ids.contains(event_id);

        let Some(event) = store.find_event(event_filter.room_id, event_id).await? else {
            // The events are missing once the cache was cleared, but they're still unread,
            // unless there's a newer receipt.
            if !is_new
                && latest_pending.is_none()
                && !seen_mentions.iter().any(|seen| seen == event_id)
            {
                if prev_mentions.iter().any(|prev| prev == event_id)
                    && counted_mentions.insert(event_id.to_owned())
                {
                    mentions.push(event_id.to_owned());
                }
                if prev_messages.iter().any(|prev| prev == event_id) {
                    notifying_messages.push(event_id.to_owned());
                }
            }
            continue;
        };

        // The store also has events that aren't in the timeline, like pinned ones.
        let is_misplaced = is_new && order.is_none();
        let read_until = if is_new { read_until_if_new } else { read_until };
        let is_read = order.is_some() && order <= last_read_order
            || read_until.is_some() && event.timestamp() <= read_until;

        if is_misplaced
            || is_read
            || is_redacted(event.raw())
            || has_seen_mentions(seen_mentions, &event)
            || !event_filter.filter(&event)
        {
            continue;
        }

        if is_mention(&event)
            && counted_event_id(&event).is_none_or(|event_id| counted_mentions.insert(event_id))
        {
            mentions.push(event_id.to_owned());
        }
        if marks_as_unread(event.raw(), user_id)
            && event.push_actions().is_some_and(still_notifies)
            && is_newer_than_unlisted(order)
        {
            notifying_messages.push(event_id.to_owned());
        }
    }

    // The ones that didn't fit into the list may do so now.
    if oldest_listed.is_some() && notifying_messages.len() < MAX_NOTIFYING_MESSAGES {
        read_receipts.notifying_messages =
            find_notifying_messages(user_id, event_filter, store, read_receipts, read_until_if_new)
                .await?;
    }

    read_receipts.notifying_messages.truncate(MAX_NOTIFYING_MESSAGES);
    read_receipts.num_mentions = read_receipts.mentions.len() as u64;

    Ok(())
}

/// Go through the stored events of a room to find the unread messages for
/// [`ReadReceipts::notifying_messages`], leaving out the ones that were sent
/// until `read_until`.
async fn find_notifying_messages(
    user_id: &UserId,
    event_filter: &RoomReadReceiptEventFilter<'_>,
    store: &EventCacheStoreLockGuard,
    read_receipts: &ReadReceipts,
    read_until: Option<MilliSecondsSinceUnixEpoch>,
) -> Result<Vec<OwnedEventId>> {
    let mut found =
        ReadReceipts { seen_mentions: read_receipts.seen_mentions.clone(), ..Default::default() };
    let mut counted = Counted::default();
    let mut unread_events = StoredUnreadEvents::new(event_filter.room_id, read_receipts);

    while let Some(events) = unread_events.next_chunk(store).await? {
        for event in events {
            if event_filter.filter(&event)
                && (read_until.is_none() || event.timestamp() > read_until)
            {
                found.process_event_once(&event, user_id, &mut counted);
            }
        }

        if found.notifying_messages.len() == MAX_NOTIFYING_MESSAGES {
            break;
        }
    }

    Ok(found.notifying_messages)
}

/// Goes through the stored events of a room from the newest one back to the last
/// read one.
pub(super) struct StoredUnreadEvents<'a> {
    room_id: &'a RoomId,
    /// The events that the user's latest receipts are on.
    receipt_event_ids: HashSet<OwnedEventId>,
    /// The chunk that we went through last.
    last_chunk: Option<ChunkIdentifier>,
    is_done: bool,
}

impl<'a> StoredUnreadEvents<'a> {
    pub fn new(room_id: &'a RoomId, read_receipts: &ReadReceipts) -> Self {
        let receipt_event_ids = read_receipts
            .latest_active
            .iter()
            .map(|receipt| receipt.event_id.clone())
            .chain(read_receipts.pending.iter().cloned())
            .collect();

        Self { room_id, receipt_event_ids, last_chunk: None, is_done: false }
    }

    /// Get the next events, from the newest to the oldest one, or `None` if
    /// there are no more.
    pub async fn next_chunk(
        &mut self,
        store: &EventCacheStoreLockGuard,
    ) -> Result<Option<Vec<TimelineEvent>>> {
        if self.is_done {
            return Ok(None);
        }

        let linked_chunk_id = LinkedChunkId::Room(self.room_id);
        let chunk = match self.last_chunk {
            Some(last_chunk) => store.load_previous_chunk(linked_chunk_id, last_chunk).await?,
            None => store.load_last_chunk(linked_chunk_id).await?.0,
        };
        let Some(RawChunk { content, identifier, .. }) = chunk else { return Ok(None) };
        self.last_chunk = Some(identifier);

        let mut unread_events = match content {
            ChunkContent::Items(events) => events,
            ChunkContent::Gap(_) => vec![],
        };
        if let Some(index) = unread_events.iter().rposition(|event| {
            event.event_id().is_some_and(|event_id| self.receipt_event_ids.contains(event_id))
        }) {
            unread_events.drain(..=index);
            self.is_done = true;
        }
        unread_events.reverse();

        Ok(Some(unread_events))
    }
}

/// Is there a gap somewhere after the given event?
fn has_gap_after(linked_chunk: &EventLinkedChunk, event_id: &EventId) -> bool {
    chunks_after(linked_chunk, event_id).any(|chunk| chunk.is_gap())
}

/// Get the chunks after the one that has the given event, so all the loaded
/// ones if the event isn't loaded.
fn chunks_after<'a>(
    linked_chunk: &'a EventLinkedChunk,
    event_id: &'a EventId,
) -> impl Iterator<Item = &'a Chunk<DEFAULT_CHUNK_CAPACITY, TimelineEvent, Gap>> {
    linked_chunk.rchunks().take_while(move |chunk| match chunk.content() {
        ChunkContent::Gap(_) => true,
        ChunkContent::Items(events) => {
            events.iter().all(|event| event.event_id() != Some(event_id))
        }
    })
}

/// Keep track of the gap that may hide mentions in a room's threads, and get
/// whether it still has to be filled.
///
/// Nothing else might fill it, since the user may have read the main timeline
/// past it, e.g. on another device.
pub(super) fn update_thread_mentions_gap(
    linked_chunk: &EventLinkedChunk,
    read_receipts: &mut ReadReceipts,
) -> bool {
    let gap = &mut read_receipts.thread_mentions_gap;

    // Remember the last event before it, since the gap itself isn't loaded
    // anymore after this sync, or when the client gets restarted.
    if gap.is_none() {
        *gap =
            linked_chunk.rchunks().skip_while(|chunk| !chunk.is_gap()).find_map(
                |chunk| match chunk.content() {
                    ChunkContent::Gap(_) => None,
                    ChunkContent::Items(events) => events.last()?.event_id().map(ToOwned::to_owned),
                },
            );
    }

    if let Some(event_id) = &*gap {
        let is_filled =
            linked_chunk.find_event(event_id).is_some() && !has_gap_after(linked_chunk, event_id);
        // Give up if one back-pagination can't load that much.
        let is_too_big = chunks_after(linked_chunk, event_id).count() > READ_RECEIPT_MAX_BATCHES;

        if is_filled || is_too_big {
            *gap = None;
        }
    }

    gap.is_some()
}

/// Update the unread mentions in a room's threads, which the room's counts
/// leave out.
///
/// They are remembered instead of recounted, since the user may read a thread
/// long after its events were unloaded from the in-memory linked chunk.
///
/// `unloaded_events` are stored events to go through as well, and
/// `prev_latest_active` is the room's latest active receipt from before this
/// update.
pub(super) async fn update_thread_mentions(
    user_id: &UserId,
    linked_chunk: &EventLinkedChunk,
    unloaded_events: &[TimelineEvent],
    event_filter: &RoomReadReceiptEventFilter<'_>,
    store: &EventCacheStoreLockGuard,
    prev_latest_active: Option<&EventId>,
    read_receipts: &mut ReadReceipts,
) -> Result<()> {
    let ReadReceipts {
        thread_mentions: mentions,
        thread_mentions_since: since,
        seen_mentions,
        latest_active,
        ..
    } = read_receipts;
    let latest_active = latest_active.as_ref().map(|receipt| &*receipt.event_id);

    if since.is_none()
        && let Some(event_id) = prev_latest_active.or(latest_active)
        && let Some(event) = store.find_event(event_filter.room_id, event_id).await?
    {
        *since = event.timestamp();
    }

    // Go through all the events, and not just the new ones, since an event may
    // get loaded or decrypted long after newer ones were read.
    let mut is_unread_in_room = true;
    let mut loaded_mentions = HashMap::new();

    for event in linked_chunk.revents().map(|(_pos, event)| event).chain(unloaded_events) {
        let Some(event_id) = event.event_id() else { continue };

        is_unread_in_room &= latest_active != Some(event_id);

        if !is_mention(event) {
            continue;
        }

        if let Some(thread_root) = event_filter.thread_root(event) {
            loaded_mentions.insert(event_id, event);

            if since.is_none_or(|since| event.timestamp() >= Some(since))
                && !mentions.iter().any(|mention| mention.event_id == event_id)
            {
                mentions.push(UnreadThreadMention {
                    event_id: event_id.to_owned(),
                    thread_root,
                    edited_event_id: edited_event_id(event),
                    sender: event.sender(),
                    unread_at: event.timestamp(),
                });
            }
        } else if is_unread_in_room {
            // The room itself counts an edit whose thread isn't known
            // (anymore), e.g. since the edited event was redacted, so don't
            // count it twice.
            mentions.retain(|mention| mention.event_id != event_id);
        }
    }

    if mentions.is_empty() {
        return Ok(());
    }

    // Unthreaded receipts cover all threads, while the others only cover their
    // own. The user's latest event in a thread is an implicit receipt.
    let mut thread_roots =
        mentions.iter().map(|mention| mention.thread_root.clone()).collect::<HashSet<_>>();
    let mut receipts = Vec::new();

    for receipt_thread in once(ReceiptThread::Unthreaded)
        .chain(thread_roots.iter().cloned().map(ReceiptThread::Thread))
    {
        for receipt_type in ALL_RECEIPT_TYPES {
            if let Ok(Some((event_id, receipt))) = event_filter
                .state_store
                .get_user_room_receipt_event(
                    event_filter.room_id,
                    receipt_type,
                    &receipt_thread,
                    user_id,
                )
                .await
            {
                receipts.push((receipt_thread.clone(), event_id, receipt.ts));
            }
        }
    }

    for (_pos, event) in linked_chunk.revents() {
        if is_implicit_read_receipt(event, user_id)
            && let Some(event_id) = event.event_id()
            && let Some(thread_root) = event_filter.thread_root(event)
            && thread_roots.remove(&thread_root)
        {
            receipts.push((
                ReceiptThread::Thread(thread_root),
                event_id.to_owned(),
                event.timestamp(),
            ));
        }
    }

    // This gives the order of any stored event, even if it isn't loaded.
    let event_ids = mentions
        .iter()
        .map(|mention| &mention.event_id)
        .chain(receipts.iter().map(|(_thread, event_id, _ts)| event_id))
        .cloned()
        .collect();
    let event_orders = store
        .filter_duplicated_events(LinkedChunkId::Room(event_filter.room_id), event_ids)
        .await?
        .into_iter()
        .filter_map(|(event_id, pos)| Some((event_id, linked_chunk.event_order(pos)?)))
        .collect::<HashMap<_, _>>();

    let mut unread_mentions = Vec::new();

    for mention in mentions.iter() {
        let stored_event;
        let event = if let Some(event) = loaded_mentions.get(&*mention.event_id) {
            Some(*event)
        } else {
            // The event is missing once the cache was cleared.
            stored_event = store.find_event(event_filter.room_id, &mention.event_id).await?;
            stored_event.as_ref()
        };

        // Mentions that older versions stored don't have this.
        let Some(unread_at) = mention.unread_at.or_else(|| event?.timestamp()) else { continue };

        let receipts = receipts.iter().filter(|(receipt_thread, ..)| match receipt_thread {
            ReceiptThread::Thread(thread_root) => *thread_root == mention.thread_root,
            _ => true,
        });
        // `None` if we don't have one of the events, e.g. because it's in a gap.
        let is_covered_by = |event_id: &EventId| {
            Some(event_orders.get(event_id)? >= event_orders.get(&mention.event_id)?)
        };

        let unread_at = receipts
            .clone()
            .filter(|(_, event_id, _)| is_covered_by(event_id) == Some(false))
            .filter_map(|(.., ts)| *ts)
            .fold(unread_at, max);

        if receipts.clone().any(|(_, event_id, ts)| {
            is_covered_by(event_id).unwrap_or_else(|| *ts > Some(unread_at))
        }) {
            continue;
        }

        let Some(event) = event else {
            if !seen_mentions.iter().any(|seen| seen == mention.counted_event_id()) {
                unread_mentions
                    .push(UnreadThreadMention { unread_at: Some(unread_at), ..mention.clone() });
            }
            continue;
        };

        if is_redacted(event.raw()) || has_seen_mentions(seen_mentions, event) {
            continue;
        }

        // If the mention was added by an edit, the edited event may be
        // redacted.
        if let Some((RelationType::Replacement, edited_event_id)) = extract_relation(event.raw())
            && let Some(edited_event) =
                store.find_event(event_filter.room_id, &edited_event_id).await?
            && is_redacted(edited_event.raw())
        {
            continue;
        }

        // Mentions that older versions stored don't have these yet.
        unread_mentions.push(UnreadThreadMention {
            edited_event_id: edited_event_id(event),
            sender: event.sender(),
            unread_at: Some(unread_at),
            ..mention.clone()
        });
    }

    *mentions = unread_mentions;

    Ok(())
}

/// Has the user seen the mentions in the event, or in the event that it edits,
/// although no read receipt covers them?
///
/// See [`ReadReceipts::seen_mentions`].
pub(super) fn has_seen_mentions(
    seen_mentions: &RingBuffer<OwnedEventId>,
    event: &TimelineEvent,
) -> bool {
    if seen_mentions.is_empty() {
        return false;
    }

    let is_seen = |event_id: &EventId| seen_mentions.iter().any(|seen| seen == event_id);

    event.event_id().is_some_and(is_seen) || counted_event_id(event).is_some_and(|id| is_seen(&id))
}

/// The event that the given one counts for in unread counts: the event that it
/// edits if it's an edit, or else itself.
fn counted_event_id(event: &TimelineEvent) -> Option<OwnedEventId> {
    edited_event_id(event).or_else(|| event.event_id().map(ToOwned::to_owned))
}

/// The event that the given one edits, if it's an edit.
fn edited_event_id(event: &TimelineEvent) -> Option<OwnedEventId> {
    match extract_relation(event.raw()) {
        Some((RelationType::Replacement, edited_event_id)) => Some(edited_event_id),
        _ => None,
    }
}

/// Is the event in a thread, or is it an edit of an event that is?
async fn is_in_thread(
    event: &TimelineEvent,
    store: &EventCacheStoreLockGuard,
    room_id: &RoomId,
) -> Result<bool> {
    if extract_thread_root(event.raw()).is_some() {
        return Ok(true);
    }

    let Some(edited_event_id) = edited_event_id(event) else { return Ok(false) };
    let edited_event = store.find_event(room_id, &edited_event_id).await?;

    Ok(edited_event.is_some_and(|event| extract_thread_root(event.raw()).is_some()))
}

/// Is the event from one of these ignored users, so that the homeserver doesn't
/// return it? It still returns their state events.
pub(in super::super) fn is_from_ignored_user(
    event: &TimelineEvent,
    ignored_users: &HashSet<OwnedUserId>,
) -> bool {
    event.sender().is_some_and(|sender| ignored_users.contains(&sender))
        && !matches!(event.raw().get_field::<IgnoredAny>("state_key"), Ok(Some(_)))
}

/// Does the event mention the user, going by its push actions?
fn is_mention(event: &TimelineEvent) -> bool {
    event.push_actions().is_some_and(|actions| actions.iter().any(Action::is_highlight))
        && !is_redacted(event.raw())
}

/// The tweak that marks a message whose push actions are outdated, since it
/// wouldn't notify the user anymore by their current push rules.
const OUTDATED_NOTIFICATION_TWEAK: &str = "org.matrix.rust_sdk.outdated_notification";

fn is_outdated_notification_tweak(action: &Action) -> bool {
    matches!(action, Action::SetTweak(tweak) if tweak.set_tweak() == OUTDATED_NOTIFICATION_TWEAK)
}

/// Does an event with these push actions notify the user, also by their current
/// push rules (see [`set_still_notifies`])?
pub(super) fn still_notifies(actions: &[Action]) -> bool {
    actions.iter().any(Action::should_notify) && !actions.iter().any(is_outdated_notification_tweak)
}

/// Mark whether a message that notified the user when it came in still would by
/// their current push rules.
///
/// The event keeps its push actions, so that it can notify them again if they
/// change their push rules back.
pub(super) fn set_still_notifies(event: &mut TimelineEvent, still_notifies: bool) {
    let mut actions = event.push_actions().unwrap_or_default().to_vec();

    actions.retain(|action| !is_outdated_notification_tweak(action));
    if !still_notifies {
        actions.extend(
            Tweak::new(OUTDATED_NOTIFICATION_TWEAK.to_owned(), None).ok().map(Action::SetTweak),
        );
    }

    event.set_push_actions(actions);
}

/// Is this a message that notified the user when it came in?
pub(super) fn is_message_that_notified(event: &TimelineEvent, user_id: &UserId) -> bool {
    event.push_actions().is_some_and(|actions| actions.iter().any(Action::should_notify))
        && marks_as_unread(event.raw(), user_id)
}

/// Is the event worth marking a timeline as unread?
pub fn marks_as_unread(event: &Raw<AnySyncTimelineEvent>, user_id: &UserId) -> bool {
    // Parse the sender from the raw event.
    if event.get_field::<OwnedUserId>("sender").ok().flatten().as_deref() == Some(user_id) {
        tracing::trace!("not interesting because sent by the current user");
        return false;
    }

    let Some(event_type) = event.get_field::<MessageLikeEventType>("type").ok().flatten() else {
        tracing::trace!(
            "failed to parse event type for event with id {:?}, skipping it",
            event.get_field::<OwnedEventId>("event_id").ok().flatten()
        );
        return false;
    };

    match event_type {
        MessageLikeEventType::Message
        | MessageLikeEventType::PollStart
        | MessageLikeEventType::UnstablePollStart
        | MessageLikeEventType::PollEnd
        | MessageLikeEventType::UnstablePollEnd
        | MessageLikeEventType::RoomEncrypted
        | MessageLikeEventType::RoomMessage
        | MessageLikeEventType::Sticker => {}

        _ => {
            tracing::trace!("not interesting because not an interesting message-like");
            return false;
        }
    }

    // Filter out edits.
    if let Some((RelationType::Replacement, _)) = extract_relation(event) {
        tracing::trace!("not interesting because edited");
        return false;
    }

    // Filter out redacted events.
    if is_redacted(event) {
        tracing::trace!("not interesting because redacted");
        return false;
    }

    true
}

/// Whether this is an implicit read receipt from `user_id`, i.e. any event they
/// sent except a profile update, since those go out to every room at once.
pub fn is_implicit_read_receipt(event: &TimelineEvent, user_id: &UserId) -> bool {
    if event.sender().as_deref() != Some(user_id) {
        return false;
    }

    if event.raw().get_field::<StateEventType>("type").ok().flatten()
        != Some(StateEventType::RoomMember)
    {
        return true;
    }

    let Ok(AnySyncTimelineEvent::State(AnySyncStateEvent::RoomMember(SyncStateEvent::Original(
        member,
    )))) = event.raw().deserialize()
    else {
        return true;
    };

    !matches!(
        member.membership_change(),
        MembershipChange::ProfileChanged { .. } | MembershipChange::None
    )
}

/// Has the event been redacted?
fn is_redacted(event: &Raw<AnySyncTimelineEvent>) -> bool {
    #[derive(serde::Deserialize)]
    struct UnsignedContent {
        redacted_because: Option<Raw<AnySyncTimelineEvent>>,
    }

    matches!(
        event.get_field::<UnsignedContent>("unsigned"),
        Ok(Some(UnsignedContent { redacted_because: Some(_) }))
    )
}

/// An inline read receipt, as a tuple.
pub(super) type ReadReceiptTuple<'a> =
    (&'a OwnedEventId, (&'a ReceiptType, (&'a UserId, &'a Receipt)));

/// A type representing `Option<ReceiptEventContent>`.
///
/// It is useful because it implements [`FromIterator`], similarly to
/// [`ReceiptEventContent`], except it produces `None` if source iterator is
/// empty instead of an empty `BTreeMap`.
pub struct MaybeReceiptEventContent(Option<ReceiptEventContent>);

impl MaybeReceiptEventContent {
    pub fn none() -> Self {
        Self(None)
    }

    #[cfg(test)]
    pub fn into_inner(self) -> Option<ReceiptEventContent> {
        self.0
    }
}

impl Deref for MaybeReceiptEventContent {
    type Target = Option<ReceiptEventContent>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for MaybeReceiptEventContent {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<'a> FromIterator<ReadReceiptTuple<'a>> for MaybeReceiptEventContent {
    fn from_iter<T>(iterator: T) -> Self
    where
        T: IntoIterator<Item = ReadReceiptTuple<'a>>,
    {
        let mut default = Self(None);

        let mut iterator = iterator.into_iter().peekable();

        if iterator.peek().is_some() {
            default.extend(iterator);
        }

        default
    }
}

impl<'a> Extend<ReadReceiptTuple<'a>> for MaybeReceiptEventContent {
    fn extend<I>(&mut self, iterator: I)
    where
        I: IntoIterator<Item = ReadReceiptTuple<'a>>,
    {
        let receipt_event_content =
            self.get_or_insert_with(|| ReceiptEventContent(BTreeMap::new()));

        for (event_id, (receipt_type, (user_id, receipt))) in iterator {
            let receipts: &mut Receipts =
                receipt_event_content.entry(event_id.clone()).or_default();
            let user_receipts: &mut UserReceipts =
                receipts.entry(receipt_type.clone()).or_default();
            user_receipts.insert(user_id.to_owned(), receipt.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, ops::Not as _};

    use matrix_sdk_base::{read_receipts::ReadReceipts, store::MemoryStore};
    use matrix_sdk_common::{deserialized_responses::TimelineEvent, ring_buffer::RingBuffer};
    use matrix_sdk_test::{TestRoom, User, event_factory::EventFactory};
    use ruma::{
        EventId, MilliSecondsSinceUnixEpoch, event_id,
        events::{
            receipt::{Receipt, ReceiptThread, ReceiptType},
            room::{member::MembershipState, message::MessageType},
        },
        owned_event_id,
        push::{Action, HighlightTweakValue, Tweak},
    };

    use super::{
        EventFilter, MaybeReceiptEventContent, ReadReceiptsExt as _, RoomReadReceiptEventFilter,
        marks_as_unread, select_best_receipt,
    };
    use crate::event_cache::caches::event_linked_chunk::EventLinkedChunk;

    #[test]
    fn test_room_message_marks_as_unread() {
        let user_id = User::Alice;
        let other_user_id = User::Bob;

        let f = EventFactory::new();

        // A message from somebody else marks the room as unread...
        let ev = f.text_msg("A").event_id(event_id!("$ida")).sender(other_user_id).into_raw_sync();
        assert!(marks_as_unread(&ev, user_id.into()));

        // ... but a message from ourselves doesn't.
        let ev = f.text_msg("A").event_id(event_id!("$ida")).sender(user_id).into_raw_sync();
        assert!(marks_as_unread(&ev, user_id.into()).not());
    }

    #[test]
    fn test_room_edit_does_not_mark_as_unread() {
        let user_id = User::Alice;
        let other_user_id = User::Bob;

        // An edit to a message from somebody else doesn't mark the room as
        // unread.
        let ev = EventFactory::new()
            .text_msg("* edited message")
            .edit(
                event_id!("$someeventid:localhost"),
                MessageType::text_plain("edited message").into(),
            )
            .event_id(event_id!("$ida"))
            .sender(other_user_id)
            .into_raw_sync();

        assert!(marks_as_unread(&ev, user_id.into()).not());
    }

    #[test]
    fn test_redaction_does_not_mark_room_as_unread() {
        let user_id = User::Alice;
        let other_user_id = User::Bob;

        // A redact of a message from somebody else doesn't mark the room as
        // unread.
        let ev = EventFactory::new()
            .redaction(event_id!("$151957878228ssqrj:localhost"))
            .sender(other_user_id)
            .event_id(event_id!("$151957878228ssqrJ:localhost"))
            .into_raw_sync();

        assert!(marks_as_unread(&ev, user_id.into()).not());
    }

    #[test]
    fn test_reaction_does_not_mark_room_as_unread() {
        let user_id = User::Alice;
        let other_user_id = User::Bob;

        // A reaction from somebody else to a message doesn't mark the room as
        // unread.
        let ev = EventFactory::new()
            .reaction(event_id!("$15275047031IXQRj:localhost"), "👍")
            .sender(other_user_id)
            .event_id(event_id!("$15275047031IXQRi:localhost"))
            .into_raw_sync();

        assert!(marks_as_unread(&ev, user_id.into()).not());
    }

    #[test]
    fn test_state_event_does_not_mark_as_unread() {
        let user_id = User::Alice;
        let event_id = event_id!("$1");

        let ev = EventFactory::new()
            .member(user_id)
            .membership(MembershipState::Join)
            .display_name("Alice")
            .event_id(event_id)
            .into_raw_sync();
        assert!(marks_as_unread(&ev, user_id.into()).not());

        let other_user_id = User::Bob;
        assert!(marks_as_unread(&ev, other_user_id.into()).not());
    }

    #[test]
    fn test_redacted_event_does_not_count_as_notification() {
        use ruma::events::room::message::RedactedRoomMessageEventContent;

        let user_id = User::Alice;
        let other_user_id = User::Bob;

        // An event that notified when it arrived (e.g. because it was
        // undecryptable) and was redacted since: it keeps its push actions.
        let mut event = EventFactory::new()
            .redacted(other_user_id, RedactedRoomMessageEventContent::new())
            .event_id(event_id!("$ida"))
            .into_event();
        event.set_push_actions(vec![Action::Notify]);

        let mut receipts = ReadReceipts::default();
        receipts.process_event(&event, user_id.into());
        assert_eq!(receipts.num_unread, 0);
        assert_eq!(receipts.num_notifications, 0, "redacted event counted as a notification");
    }

    #[test]
    fn test_count_unread_and_mentions() {
        fn make_event(user_id: User, push_actions: Vec<Action>) -> TimelineEvent {
            let mut ev = EventFactory::new()
                .text_msg("A")
                .sender(user_id)
                .event_id(event_id!("$ida"))
                .into_event();
            ev.set_push_actions(push_actions);
            ev
        }

        let user_id = User::Alice;
        let other_user_id = User::Bob;

        // An interesting event from oneself doesn't count as a new unread
        // message.
        let event = make_event(user_id, Vec::new());
        let mut receipts = ReadReceipts::default();
        receipts.process_event(&event, user_id.into());
        assert_eq!(receipts.num_unread, 0);
        assert_eq!(receipts.num_mentions, 0);
        assert_eq!(receipts.num_notifications, 0);

        // An interesting event from someone else does count as a new unread
        // message.
        let event = make_event(other_user_id, Vec::new());
        let mut receipts = ReadReceipts::default();
        receipts.process_event(&event, user_id.into());
        assert_eq!(receipts.num_unread, 1);
        assert_eq!(receipts.num_mentions, 0);
        assert_eq!(receipts.num_notifications, 0);

        // Push actions computed beforehand are respected.
        let event = make_event(other_user_id, vec![Action::Notify]);
        let mut receipts = ReadReceipts::default();
        receipts.process_event(&event, user_id.into());
        assert_eq!(receipts.num_unread, 1);
        assert_eq!(receipts.num_mentions, 0);
        assert_eq!(receipts.num_notifications, 1);

        let event = make_event(
            other_user_id,
            vec![Action::SetTweak(Tweak::Highlight(HighlightTweakValue::Yes))],
        );
        let mut receipts = ReadReceipts::default();
        receipts.process_event(&event, user_id.into());
        assert_eq!(receipts.num_unread, 1);
        assert_eq!(receipts.num_mentions, 1);
        assert_eq!(receipts.num_notifications, 0);

        let event = make_event(
            other_user_id,
            vec![Action::SetTweak(Tweak::Highlight(HighlightTweakValue::Yes)), Action::Notify],
        );
        let mut receipts = ReadReceipts::default();
        receipts.process_event(&event, user_id.into());
        assert_eq!(receipts.num_unread, 1);
        assert_eq!(receipts.num_mentions, 1);
        assert_eq!(receipts.num_notifications, 1);

        // Technically this `push_actions` set would be a bug somewhere else,
        // but let's make sure to resist against it.
        let event = make_event(other_user_id, vec![Action::Notify, Action::Notify]);
        let mut receipts = ReadReceipts::default();
        receipts.process_event(&event, user_id.into());
        assert_eq!(receipts.num_unread, 1);
        assert_eq!(receipts.num_mentions, 0);
        assert_eq!(receipts.num_notifications, 1);
    }

    #[test]
    fn test_find_and_process_events() {
        let ev0 = event_id!("$0");
        let user_id = User::Alice;

        // When provided with no events, we report not finding the event to
        // which the receipt relates.
        let mut receipts = ReadReceipts::default();
        assert!(receipts.find_and_process_events(ev0, user_id.into(), [].iter().rev()).not());
        assert_eq!(receipts.num_unread, 0);
        assert_eq!(receipts.num_notifications, 0);
        assert_eq!(receipts.num_mentions, 0);

        // When provided with one event, that's not the receipt event, we don't
        // count it.
        fn make_event(event_id: &EventId) -> TimelineEvent {
            EventFactory::new().text_msg("A").sender(User::Bob).event_id(event_id).into()
        }

        let mut receipts = ReadReceipts {
            num_unread: 42,
            num_notifications: 13,
            num_mentions: 37,
            ..Default::default()
        };
        assert!(
            receipts
                .find_and_process_events(
                    ev0,
                    user_id.into(),
                    [make_event(event_id!("$1"))].iter().rev()
                )
                .not()
        );
        assert_eq!(receipts.num_unread, 42);
        assert_eq!(receipts.num_notifications, 13);
        assert_eq!(receipts.num_mentions, 37);

        // When provided with one event that's the receipt target, we find it,
        // reset the count, and since there's nothing else, we stop there and
        // end up with zero counts.
        let mut receipts = ReadReceipts {
            num_unread: 42,
            num_notifications: 13,
            num_mentions: 37,
            ..Default::default()
        };
        assert!(receipts.find_and_process_events(
            ev0,
            user_id.into(),
            [make_event(ev0)].iter().rev()
        ));
        assert_eq!(receipts.num_unread, 0);
        assert_eq!(receipts.num_notifications, 0);
        assert_eq!(receipts.num_mentions, 0);

        // When provided with multiple events and not the receipt event, we do
        // not count anything..
        let mut receipts = ReadReceipts {
            num_unread: 42,
            num_notifications: 13,
            num_mentions: 37,
            ..Default::default()
        };
        assert!(
            receipts
                .find_and_process_events(
                    ev0,
                    user_id.into(),
                    [
                        make_event(event_id!("$1")),
                        make_event(event_id!("$2")),
                        make_event(event_id!("$3"))
                    ]
                    .iter()
                    .rev(),
                )
                .not()
        );
        assert_eq!(receipts.num_unread, 42);
        assert_eq!(receipts.num_notifications, 13);
        assert_eq!(receipts.num_mentions, 37);

        // When provided with multiple events including one that's the receipt
        // event, we find it and count from it.
        let mut receipts = ReadReceipts {
            num_unread: 42,
            num_notifications: 13,
            num_mentions: 37,
            ..Default::default()
        };
        assert!(
            receipts.find_and_process_events(
                ev0,
                user_id.into(),
                [
                    make_event(event_id!("$1")),
                    make_event(ev0),
                    make_event(event_id!("$2")),
                    make_event(event_id!("$3"))
                ]
                .iter()
                .rev(),
            )
        );
        assert_eq!(receipts.num_unread, 2);
        assert_eq!(receipts.num_notifications, 0);
        assert_eq!(receipts.num_mentions, 0);

        // Even if duplicates are present in the new events list, the count is
        // correct.
        let mut receipts = ReadReceipts {
            num_unread: 42,
            num_notifications: 13,
            num_mentions: 37,
            ..Default::default()
        };
        assert!(
            receipts.find_and_process_events(
                ev0,
                user_id.into(),
                [
                    make_event(ev0),
                    make_event(event_id!("$1")),
                    make_event(ev0),
                    make_event(event_id!("$2")),
                    make_event(event_id!("$3"))
                ]
                .iter()
                .rev(),
            )
        );
        assert_eq!(receipts.num_unread, 2);
        assert_eq!(receipts.num_notifications, 0);
        assert_eq!(receipts.num_mentions, 0);
    }

    #[test]
    fn test_compute_unread_counts_with_threading_enabled() {
        fn make_in_thread_event(
            user_id: User,
            room_id: TestRoom,
            thread_root: &EventId,
        ) -> TimelineEvent {
            EventFactory::new()
                .room(room_id)
                .text_msg("A")
                .sender(user_id)
                .event_id(event_id!("$ida"))
                .in_thread(thread_root, event_id!("$latest_event"))
                .into_event()
        }

        let mut receipts = ReadReceipts::default();

        let state_store = MemoryStore::new();
        let room_id = TestRoom::Default;
        let own_alice = User::Alice;
        let bob = User::Bob;

        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: true,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // Threaded messages from myself or other users shouldn't change the
        // unread counts.
        for event in [
            make_in_thread_event(own_alice, room_id, event_id!("$some_thread_root")),
            make_in_thread_event(own_alice, room_id, event_id!("$some_other_thread_root")),
            make_in_thread_event(bob, room_id, event_id!("$some_thread_root")),
            make_in_thread_event(bob, room_id, event_id!("$some_other_thread_root")),
        ]
        .into_iter()
        .filter(|event| event_filter.filter(event))
        {
            receipts.process_event(&event, own_alice.into());
        }

        assert_eq!(receipts.num_unread, 0);
        assert_eq!(receipts.num_mentions, 0);
        assert_eq!(receipts.num_notifications, 0);

        // Processing an unthreaded message should still count as unread.
        for event in [EventFactory::new()
            .room(room_id)
            .text_msg("A")
            .sender(bob)
            .event_id(event_id!("$ida"))
            .into_event()]
        .into_iter()
        .filter(|event| event_filter.filter(event))
        {
            receipts.process_event(&event, own_alice.into());
        }

        assert_eq!(receipts.num_unread, 1);
        assert_eq!(receipts.num_mentions, 0);
        assert_eq!(receipts.num_notifications, 0);
    }

    #[test]
    fn test_select_best_receipt_noop() {
        let room_id = TestRoom::Default;
        let f = EventFactory::new().room(room_id).sender(User::Alice);

        // Create a non-empty linked chunk, with no messages sent by the current
        // user.
        let mut linked_chunk = EventLinkedChunk::new();
        linked_chunk.push_events(vec![
            f.text_msg("Event 1").event_id(event_id!("$1")).into_event(),
            f.text_msg("Event 2").event_id(event_id!("$2")).into_event(),
            f.text_msg("Event 3").event_id(event_id!("$3")).into_event(),
        ]);

        let state_store = MemoryStore::new();
        let own_user_id = User::Default;

        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: false,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // When there are no pending receipts,
        let mut pending_receipts = RingBuffer::new(NonZeroUsize::new(16).unwrap());
        // And no new receipt,
        let new_receipt_event = None;
        // And no active receipt,
        let active_receipt = None;

        // Then there's no best receipt.
        let receipt = select_best_receipt(
            own_user_id.into(),
            &linked_chunk,
            &event_filter,
            &mut pending_receipts,
            new_receipt_event,
            active_receipt,
        );
        assert!(receipt.is_none());
        // And there are no pending receipts.
        assert!(pending_receipts.is_empty());
    }

    #[test]
    fn test_select_best_receipt_implicit() {
        let room_id = TestRoom::Default;
        let f = EventFactory::new().room(room_id).sender(User::Alice);
        let own_user_id = User::Default;

        // Create a non-empty linked chunk, with one message sent by the current
        // user, which will act as an implicit read receipt.
        let mut linked_chunk = EventLinkedChunk::new();
        linked_chunk.push_events(vec![
            f.text_msg("Event 1").event_id(event_id!("$1")).into_event(),
            f.text_msg("Event 2").event_id(event_id!("$2")).sender(own_user_id).into_event(),
            f.text_msg("Event 3").event_id(event_id!("$3")).into_event(),
        ]);

        // When there are no pending receipts,
        let mut pending_receipts = RingBuffer::new(NonZeroUsize::new(16).unwrap());
        // And no new receipt,
        let new_receipt_event = None;
        // And no active receipt,
        let active_receipt = None;

        let state_store = MemoryStore::new();
        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: false,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // Then there's a new best receipt, which is the implicit one.
        let receipt = select_best_receipt(
            own_user_id.into(),
            &linked_chunk,
            &event_filter,
            &mut pending_receipts,
            new_receipt_event,
            active_receipt,
        );
        assert_eq!(receipt.unwrap(), "$2");
        // And there are no pending receipts.
        assert!(pending_receipts.is_empty());
    }

    #[test]
    fn test_select_best_receipt_active_receipt() {
        let room_id = TestRoom::Default;
        let f = EventFactory::new().room(room_id).sender(User::Alice);

        // Create a non-empty linked chunk, with no messages sent by the current
        // user.
        let mut linked_chunk = EventLinkedChunk::new();
        linked_chunk.push_events(vec![
            f.text_msg("Event 1").event_id(event_id!("$1")).into_event(),
            f.text_msg("Event 2").event_id(event_id!("$2")).into_event(),
            f.text_msg("Event 3").event_id(event_id!("$3")).into_event(),
        ]);

        let own_user_id = User::Default;

        // When there are no pending receipts,
        let mut pending_receipts = RingBuffer::new(NonZeroUsize::new(16).unwrap());
        // And no new receipt,
        let new_receipt_event = None;
        // And an active receipt pointing at $2,
        let active_receipt = Some(event_id!("$2"));

        let state_store = MemoryStore::new();
        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: false,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // Then the best receipt is still $2.
        let receipt = select_best_receipt(
            own_user_id.into(),
            &linked_chunk,
            &event_filter,
            &mut pending_receipts,
            new_receipt_event,
            active_receipt,
        );
        assert_eq!(receipt.unwrap(), "$2");
        // And there are no pending receipts.
        assert!(pending_receipts.is_empty());
    }

    #[test]
    fn test_select_best_receipt_new_receipt_event() {
        let room_id = TestRoom::Default;
        let f = EventFactory::new().room(room_id).sender(User::Alice);
        let own_user_id = User::Default;

        // Create a non-empty linked chunk, with no messages sent by the current
        // user.
        let mut linked_chunk = EventLinkedChunk::new();
        linked_chunk.push_events(vec![
            f.text_msg("Event 1").event_id(event_id!("$1")).into_event(),
            f.text_msg("Event 2").event_id(event_id!("$2")).into_event(),
            f.text_msg("Event 3").event_id(event_id!("$3")).into_event(),
        ]);

        // When there are no pending receipts,
        let mut pending_receipts = RingBuffer::new(NonZeroUsize::new(16).unwrap());

        // And a new receipt event which points to $2,
        let new_receipt_event = Some(
            f.read_receipts()
                .add(event_id!("$2"), own_user_id, ReceiptType::Read, ReceiptThread::Unthreaded)
                .into_content(),
        );

        // And no active receipt,
        let active_receipt = None;

        let state_store = MemoryStore::new();
        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: false,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // Then there's a new best receipt, which is the explicit one from the
        // event
        let receipt = select_best_receipt(
            own_user_id.into(),
            &linked_chunk,
            &event_filter,
            &mut pending_receipts,
            new_receipt_event.as_ref(),
            active_receipt,
        );
        assert_eq!(receipt.unwrap(), "$2");
        // And there are no pending receipts.
        assert!(pending_receipts.is_empty());
    }

    #[test]
    fn test_select_best_receipt_stashes_pending_receipts() {
        let room_id = TestRoom::Default;
        let f = EventFactory::new().room(room_id).sender(User::Alice);
        let own_user_id = User::Default;

        // Create a non-empty linked chunk, with no messages sent by the current
        // user.
        let mut linked_chunk = EventLinkedChunk::new();
        linked_chunk.push_events(vec![
            f.text_msg("Event 1").event_id(event_id!("$1")).into_event(),
            f.text_msg("Event 2").event_id(event_id!("$2")).into_event(),
            f.text_msg("Event 3").event_id(event_id!("$3")).into_event(),
        ]);

        // When there are no pending receipts,
        let mut pending_receipts = RingBuffer::new(NonZeroUsize::new(16).unwrap());

        // And a new receipt event, for an event we don't know about,
        let new_receipt_event = Some(
            f.read_receipts()
                .add(event_id!("$4"), own_user_id, ReceiptType::Read, ReceiptThread::Unthreaded)
                .into_content(),
        );

        // And no active receipt,
        let active_receipt = None;

        let state_store = MemoryStore::new();
        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: false,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // Then there's no new best receipts.
        let receipt = select_best_receipt(
            own_user_id.into(),
            &linked_chunk,
            &event_filter,
            &mut pending_receipts,
            new_receipt_event.as_ref(),
            active_receipt,
        );

        assert!(receipt.is_none());
        // And there's a new pending receipt for $4.
        assert_eq!(pending_receipts.len(), 1);
        assert_eq!(pending_receipts.get(0).unwrap(), "$4");
    }

    #[test]
    fn test_select_best_receipt_matched_pending_receipt() {
        let room_id = TestRoom::Default;
        let f = EventFactory::new().room(room_id).sender(User::Alice);
        let own_user_id = User::Default;

        // Create a non-empty linked chunk, with no messages sent by the current
        // user.
        let mut linked_chunk = EventLinkedChunk::new();
        linked_chunk.push_events(vec![
            f.text_msg("Event 1").event_id(event_id!("$1")).into_event(),
            f.text_msg("Event 2").event_id(event_id!("$2")).into_event(),
            f.text_msg("Event 3").event_id(event_id!("$3")).into_event(),
        ]);

        // When there is a pending receipt for $2,
        let mut pending_receipts = RingBuffer::new(NonZeroUsize::new(16).unwrap());
        pending_receipts.push(owned_event_id!("$2"));

        // And no new receipt event,
        let new_receipt_event = None;

        // And no active receipt,
        let active_receipt = None;

        let state_store = MemoryStore::new();
        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: false,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // Then there's a new best receipt, which is the matched pending
        // receipt.
        let receipt = select_best_receipt(
            own_user_id.into(),
            &linked_chunk,
            &event_filter,
            &mut pending_receipts,
            new_receipt_event.as_ref(),
            active_receipt,
        );
        assert_eq!(receipt.unwrap(), "$2");
        // And there are no more pending receipts.
        assert!(pending_receipts.is_empty());
    }

    #[test]
    fn test_select_best_receipt_mixed() {
        let room_id = TestRoom::Default;
        let f = EventFactory::new().room(room_id).sender(User::Alice);
        let own_user_id = User::Default;

        // Create a non-empty linked chunk, with one message sent by the current
        // user, which will act as an implicit read receipt.
        let mut linked_chunk = EventLinkedChunk::new();
        linked_chunk.push_events(vec![
            f.text_msg("Event 1").event_id(event_id!("$1")).into_event(),
            f.text_msg("Event 2").event_id(event_id!("$2")).into_event(),
            f.text_msg("Event 3").event_id(event_id!("$3")).sender(own_user_id).into_event(),
            f.text_msg("Event 4").event_id(event_id!("$4")).into_event(),
            f.text_msg("Event 5").event_id(event_id!("$5")).into_event(),
        ]);

        // When there is a pending receipt for $2, and $6,
        let mut pending_receipts = RingBuffer::new(NonZeroUsize::new(16).unwrap());
        pending_receipts.push(owned_event_id!("$2"));
        pending_receipts.push(owned_event_id!("$6"));

        // And a new receipt event pointing at $4 and $6,
        let new_receipt_event = Some(
            f.read_receipts()
                .add(event_id!("$4"), own_user_id, ReceiptType::Read, ReceiptThread::Unthreaded)
                .add(event_id!("$7"), own_user_id, ReceiptType::ReadPrivate, ReceiptThread::Main)
                .into_content(),
        );

        // And an active receipt point at $1,
        let active_receipt = Some(event_id!("$1"));

        let state_store = MemoryStore::new();
        let event_filter = RoomReadReceiptEventFilter {
            room_id: room_id.into(),
            with_threading_support: false,
            thread_roots: Default::default(),
            unplaced_own_events: Default::default(),
            state_store: &state_store,
        };

        // Then there's a new best receipt, which is the most advanced in the
        // linked chunk: $4.
        let receipt = select_best_receipt(
            own_user_id.into(),
            &linked_chunk,
            &event_filter,
            &mut pending_receipts,
            new_receipt_event.as_ref(),
            active_receipt,
        );
        assert_eq!(receipt.unwrap(), "$4");

        // Receipt 6 is still pending, and there's a new pending receipt for 7
        // too. ($2 has been cleaned because it has been seen).
        assert_eq!(pending_receipts.len(), 2);
        assert!(pending_receipts.iter().any(|ev| ev == event_id!("$6")));
        assert!(pending_receipts.iter().any(|ev| ev == event_id!("$7")));
    }

    #[test]
    fn test_maybe_receipt_event_content_from_empty_iterator() {
        let maybe: MaybeReceiptEventContent = std::iter::empty().collect();

        assert!(maybe.is_none());
    }

    #[test]
    fn test_maybe_receipt_event_content_from_iterator() {
        let maybe: MaybeReceiptEventContent = vec![(
            &event_id!("$ev").to_owned(),
            (
                &ReceiptType::Read,
                (User::Alice.into(), &Receipt::new(MilliSecondsSinceUnixEpoch::now())),
            ),
        )]
        .into_iter()
        .collect();

        assert!(maybe.is_some());

        let receipt_event_content = maybe.into_inner().unwrap();
        assert_eq!(receipt_event_content.len(), 1);
        assert!(receipt_event_content.contains_key(event_id!("$ev")));
    }
}
