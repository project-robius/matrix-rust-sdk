// Copyright 2023 The Matrix.org Foundation C.I.C.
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

//! Basic types and data structures to allow tracking of read receipts in rooms.
//!
//! These are defined in this crate because they're used in the `RoomInfo`,
//! which is also defined in this crate.
//!
//! All the fields are public by default, because they're mutated by other
//! crates upwards in the dependency tree (notably by the event cache in the
//! matrix-sdk crate).

use std::num::NonZeroUsize;

use matrix_sdk_common::ring_buffer::RingBuffer;
use ruma::{EventId, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedUserId};
use serde::{Deserialize, Serialize};

/// How many messages [`ReadReceipts::notifying_messages`] lists at most.
pub const MAX_NOTIFYING_MESSAGES: usize = 32;

/// The latest read receipt known for a room.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct LatestReadReceipt {
    /// The id of the event the read receipt is referring to. (Not the read
    /// receipt event id.)
    pub event_id: OwnedEventId,

    /// Who sent that event, if we know. Unlike the event itself, this is still
    /// there after the event cache was cleared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<OwnedUserId>,

    /// When that event was sent, or if we never had it, when the user read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<MilliSecondsSinceUnixEpoch>,
}

/// A mention of the user in a thread that they haven't read yet.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct UnreadThreadMention {
    /// The id of the event that mentions the user.
    pub event_id: OwnedEventId,

    /// The id of the root event of its thread.
    pub thread_root: OwnedEventId,

    /// The id of the event that it edits, if it's an edit that added the
    /// mention. An event and its edits count as one mention.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edited_event_id: Option<OwnedEventId>,

    /// Who sent the event. Unlike the event itself, this is still there after
    /// the event cache was cleared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<OwnedUserId>,

    /// The last time at which the user hadn't read the event yet as far as we
    /// know, so at first when it was sent.
    ///
    /// If we can't tell whether a receipt covers it by the order of the events,
    /// because one of them is missing, then only a receipt from after this time
    /// does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unread_at: Option<MilliSecondsSinceUnixEpoch>,
}

impl UnreadThreadMention {
    /// The id of the event that this mention counts for: the event that it
    /// edits, or else itself.
    pub fn counted_event_id(&self) -> &EventId {
        self.edited_event_id.as_deref().unwrap_or(&self.event_id)
    }
}

/// Public data about read receipts collected during processing of that room.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ReadReceipts {
    /// Does the room have unread messages?
    pub num_unread: u64,

    /// Does the room have unread events that should notify?
    ///
    /// This goes by the push rules from when each event came in, and it also
    /// counts events that aren't messages, like redactions. It can be too high
    /// while the last read event isn't loaded.
    /// [`Self::notifying_messages`] is more precise.
    pub num_notifications: u64,

    /// Does the room have messages causing highlights for the users? (aka
    /// mentions)
    pub num_mentions: u64,

    /// The events that [`Self::num_mentions`] counts, from newest to oldest.
    ///
    /// An edit that added a mention is in here itself, not the event it edits.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<OwnedEventId>,

    /// The newest unread messages that notified the user when they came in, and
    /// that still would by the current push rules, from newest to oldest.
    ///
    /// It has all of them, unless there are more than
    /// [`MAX_NOTIFYING_MESSAGES`]. The app has to call
    /// `EventCache::recheck_notifying_messages()` after the push rules changed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notifying_messages: Vec<OwnedEventId>,

    /// The unread mentions in the room's threads, in no particular order, if
    /// thread support is enabled. The counts above don't include them.
    ///
    /// An event and its edits can be in here more than once, but count once
    /// (see [`UnreadThreadMention::counted_event_id`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub thread_mentions: Vec<UnreadThreadMention>,

    /// The time from which on mentions are added to [`Self::thread_mentions`].
    ///
    /// It's the time of the first latest active receipt that we knew of: the
    /// user was likely done with anything older long ago, so loading older
    /// events must not bring it up again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_mentions_since: Option<MilliSecondsSinceUnixEpoch>,

    /// The last event before a gap that may hide more mentions in threads,
    /// until that gap is filled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_mentions_gap: Option<OwnedEventId>,

    /// Events whose mentions the user has seen, although no read receipt
    /// covers them, which the counts and lists above leave out.
    ///
    /// This includes the mentions that later edits add to these events, which
    /// a receipt on an event doesn't cover. Only the latest ones are kept.
    #[serde(
        default = "new_seen_mentions_ring_buffer",
        skip_serializing_if = "RingBuffer::is_empty"
    )]
    pub seen_mentions: RingBuffer<OwnedEventId>,

    /// The latest read receipt (main-threaded or unthreaded) known for the
    /// room.
    pub latest_active: Option<LatestReadReceipt>,

    /// Read receipts that haven't been matched to their event.
    ///
    /// This might mean that the read receipt is in the past further than we
    /// recall (i.e. before the first event we've ever cached), or in the future
    /// (i.e. the event is lagging behind because of federation).
    ///
    /// Note: this contains event ids of the event _targets_ of the receipts,
    /// not the event ids of the receipt events themselves.
    #[serde(default = "new_nonempty_ring_buffer")]
    pub pending: RingBuffer<OwnedEventId>,

    /// The newest receipt, while it's [`Self::pending`] and may be ahead of
    /// [`Self::latest_active`].
    ///
    /// If the homeserver doesn't return its event, we can still go by its time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_pending: Option<LatestReadReceipt>,
}

impl Default for ReadReceipts {
    fn default() -> Self {
        Self {
            num_unread: Default::default(),
            num_notifications: Default::default(),
            num_mentions: Default::default(),
            mentions: Default::default(),
            notifying_messages: Default::default(),
            thread_mentions: Default::default(),
            thread_mentions_since: Default::default(),
            thread_mentions_gap: Default::default(),
            seen_mentions: new_seen_mentions_ring_buffer(),
            latest_active: Default::default(),
            pending: new_nonempty_ring_buffer(),
            latest_pending: Default::default(),
        }
    }
}

impl ReadReceipts {
    /// Whether the user has seen the mentions in the given event, although no
    /// read receipt covers it (see [`Self::seen_mentions`]).
    pub fn has_seen_mentions_in(&self, event_id: &EventId) -> bool {
        self.seen_mentions.iter().any(|seen| seen == event_id)
    }

    /// Replace [`Self::latest_active`] by a receipt on a different event, since
    /// the homeserver doesn't return its current one.
    ///
    /// The current one is only [`Self::pending`] from then on, so that it's used
    /// again if it ever shows up.
    pub fn replace_latest_active(&mut self, receipt: LatestReadReceipt) {
        if let Some(replaced) = self.latest_active.replace(receipt) {
            self.add_pending(replaced.event_id);
        }
    }

    /// Is the event in [`Self::pending`]?
    pub fn is_pending(&self, event_id: &EventId) -> bool {
        self.pending.iter().any(|pending| pending == event_id)
    }

    /// Add an event to [`Self::pending`], unless it's in there already.
    pub fn add_pending(&mut self, event_id: OwnedEventId) {
        if !self.is_pending(&event_id) {
            self.pending.push(event_id);
        }
    }

    /// Use a receipt that the user sent at the given time as
    /// [`Self::latest_pending`] if it's the newest one.
    pub fn update_latest_pending(
        &mut self,
        event_id: &EventId,
        time: Option<MilliSecondsSinceUnixEpoch>,
    ) {
        let is_newest = [&self.latest_active, &self.latest_pending]
            .into_iter()
            .flatten()
            .all(|receipt| receipt.event_id != event_id && receipt.time < time);

        if is_newest {
            self.latest_pending =
                Some(LatestReadReceipt { event_id: event_id.to_owned(), sender: None, time });
        }
    }

    /// Remove [`Self::latest_pending`] if it isn't pending anymore, or if
    /// [`Self::latest_active`] is ahead of it.
    pub fn forget_outdated_latest_pending(&mut self) {
        if let Some(receipt) = &self.latest_pending
            && (!self.is_pending(&receipt.event_id)
                || self.latest_active.as_ref().is_some_and(|active| active.time >= receipt.time))
        {
            self.latest_pending = None;
        }
    }

    /// Get the event to go by instead of the given one while that's in
    /// [`Self::pending`], i.e. the one that [`Self::latest_active`] is on.
    pub fn stand_in_for_pending(&self, event_id: &EventId) -> Option<&EventId> {
        let latest_active = self.latest_active.as_ref()?;
        self.is_pending(event_id).then_some(&*latest_active.event_id)
    }
}

fn new_nonempty_ring_buffer() -> RingBuffer<OwnedEventId> {
    // 10 pending read receipts per room should be enough for everyone. SAFETY:
    // `unwrap` is safe because 10 is not zero.
    RingBuffer::new(NonZeroUsize::new(10).unwrap())
}

fn new_seen_mentions_ring_buffer() -> RingBuffer<OwnedEventId> {
    // Edits that add a mention to an earlier event are rare. SAFETY: `unwrap`
    // is safe because 32 is not zero.
    RingBuffer::new(NonZeroUsize::new(32).unwrap())
}
