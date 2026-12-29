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

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    ops::Not,
    sync::Arc,
};

use aggregator::EphemeralEvents;
use eyeball::SharedObservable;
use eyeball_im::VectorDiff;
use matrix_sdk_base::{
    ThreadingSupport,
    event_cache::Event,
    linked_chunk::{ChunkContent, LinkedChunkId, Position},
    sync::{JoinedRoomUpdate, LeftRoomUpdate, Timeline},
};
use ruma::{OwnedEventId, RoomId, room_version_rules::RoomVersionRules};
use tokio::sync::{
    Mutex, MutexGuard, OnceCell, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock,
    broadcast::Sender, mpsc,
};

use self::{
    read_receipts::MaybeReceiptEventContent, room::RoomEventCacheUpdate,
    subscriber::AutoShrinkMessage, thread::ThreadEventCacheUpdate,
};
use super::{
    EventCacheError, EventsOrigin, Result, back_pagination_queue::BackPaginationQueue, states,
};
use crate::{client::WeakClient, room::WeakRoom};

mod aggregator;
pub mod event_focused;
pub mod event_linked_chunk;
pub mod pagination;
pub mod pinned_events;
pub mod read_receipts;
pub mod room;
pub mod subscriber;
pub mod thread;

/// A type to hold all the caches for a given room.
#[derive(Debug)]
pub(super) struct Caches {
    /// The one and only [`RoomEventCache`].
    ///
    /// [`RoomEventCache`]: room::RoomEventCache
    pub room: room::RoomEventCache,

    /// All the lazily-loaded [`ThreadEventCache`].
    ///
    /// [`ThreadEventCache`]: thread::ThreadEventCache
    // An `Arc` is used to get an owned lock.
    pub threads: Arc<RwLock<HashMap<OwnedEventId, thread::ThreadEventCache>>>,

    /// The one and only [`PinnedEventsCache`].
    ///
    /// [`PinnedEventsCache`]: pinned_events::PinnedEventsCache
    pub pinned_events: OnceCell<pinned_events::PinnedEventsCache>,

    /// All the lazily-loaded [`EventFocusedCache`].
    ///
    /// [`EventFocusedCache`]: event_focused::EventFocusedCache
    // An `Arc` is used to get an owned lock.
    pub event_focused:
        Arc<RwLock<HashMap<event_focused::EventFocusedCacheKey, event_focused::EventFocusedCache>>>,

    /// Held while new events are being added to the room and then to its
    /// threads, so that a sync and a back-pagination can't mix up the order of
    /// a thread's events.
    threads_update_lock: Mutex<()>,

    /// Internals data, used to lazily create caches.
    internals: CachesInternals,
}

#[derive(Debug)]
struct CachesInternals {
    state: states::StateLock,
    auto_shrink_sender: mpsc::Sender<AutoShrinkMessage>,
    linked_chunk_update_sender: room::LinkedChunkUpdateSender,
    room_version_rules: RoomVersionRules,
}

impl Caches {
    /// Create a new [`Caches`].
    pub async fn new(
        weak_client: &WeakClient,
        room_id: &RoomId,
        generic_update_sender: Sender<room::RoomEventCacheGenericUpdate>,
        linked_chunk_update_sender: room::LinkedChunkUpdateSender,
        auto_shrink_sender: mpsc::Sender<AutoShrinkMessage>,
        state: &states::StateLock,
        back_pagination_queue: Option<BackPaginationQueue>,
    ) -> Result<Self> {
        let Some(client) = weak_client.get() else {
            return Err(EventCacheError::ClientDropped);
        };

        let weak_room = WeakRoom::new(weak_client.clone(), room_id.to_owned());

        let room = client
            .get_room(room_id)
            .ok_or_else(|| EventCacheError::RoomNotFound { room_id: room_id.to_owned() })?;
        let room_version_rules = room.clone_info().room_version_rules_or_default();

        let pagination_status = SharedObservable::new(pagination::SharedPaginationStatus::Idle {
            hit_timeline_start: false,
        });

        let enabled_thread_support =
            matches!(client.base_client().threading_support, ThreadingSupport::Enabled { .. });

        let update_sender = room::RoomEventCacheUpdateSender::new(generic_update_sender.clone());

        let own_user_id =
            client.user_id().expect("the user must be logged in, at this point").to_owned();

        // Computed while building the state: nothing may await once the state
        // is inserted, or a cancellation or error would leave it
        // inserted without its `Caches`, making every later attempt
        // fail.
        let mut timeline_is_not_empty = false;

        let room_state = state
            .try_insert_once_with(
                states::selectors::RoomStateSelector::new(room_id.to_owned()),
                async |store_guard| {
                    let room_state = room::RoomEventCacheState::new(
                        own_user_id.clone(),
                        room_id.to_owned(),
                        weak_room.clone(),
                        room_version_rules.clone(),
                        enabled_thread_support,
                        update_sender.clone(),
                        linked_chunk_update_sender.clone(),
                        store_guard,
                        pagination_status.clone(),
                        back_pagination_queue,
                    )
                    .await?;

                    timeline_is_not_empty =
                        room_state.room_linked_chunk().revents().next().is_some();

                    Ok(room_state)
                },
            )
            .await?;

        let room_event_cache = room::RoomEventCache::new(
            room_id.to_owned(),
            weak_room,
            own_user_id,
            room_state,
            pagination_status,
            auto_shrink_sender.clone(),
            update_sender,
        );

        // If at least one event has been loaded, it means there is a timeline.
        // Let's emit a generic update.
        if timeline_is_not_empty {
            let _ = generic_update_sender
                .send(room::RoomEventCacheGenericUpdate { room_id: room_id.to_owned() });
        }

        Ok(Self {
            room: room_event_cache,
            threads: Arc::new(RwLock::new(HashMap::new())),
            pinned_events: OnceCell::new(),
            event_focused: Arc::new(RwLock::new(HashMap::new())),
            threads_update_lock: Mutex::new(()),
            internals: CachesInternals {
                state: state.clone(),
                auto_shrink_sender,
                linked_chunk_update_sender,
                room_version_rules,
            },
        })
    }

    /// Get the [`RoomEventCache`].
    ///
    /// [`RoomEventCache`]: room::RoomEventCache
    pub fn room(&self) -> &room::RoomEventCache {
        &self.room
    }

    /// Get or create a [`ThreadEventCache`].
    ///
    /// Note: it is impossible to know if `thread_id` represents a valid thread
    /// identifier. It means it's possible to create a [`ThreadEventCache`] for
    /// an event that is not a thread root.
    ///
    /// [`ThreadEventCache`]: thread::ThreadEventCache
    pub async fn thread(
        &self,
        thread_id: OwnedEventId,
    ) -> Result<
        OwnedRwLockReadGuard<
            HashMap<OwnedEventId, thread::ThreadEventCache>,
            thread::ThreadEventCache,
        >,
    > {
        Ok(
            match OwnedRwLockWriteGuard::try_downgrade_map(
                self.threads.clone().write_owned().await,
                |threads| threads.get(&thread_id),
            ) {
                // Thread exists.
                Ok(locked_cache) => locked_cache,
                // Thread does not exist, let's create it.
                Err(mut threads) => {
                    let room = &self.room;
                    let cache = thread::ThreadEventCache::new(
                        room.room_id().to_owned(),
                        thread_id.clone(),
                        room.own_user_id().to_owned(),
                        self.internals.room_version_rules.clone(),
                        room.weak_room().to_owned(),
                        &self.internals.state,
                        self.internals.auto_shrink_sender.clone(),
                        room.update_sender().generic_update_sender().clone(),
                        self.internals.linked_chunk_update_sender.clone(),
                    )
                    .await?;

                    threads.insert(thread_id.clone(), cache);

                    OwnedRwLockWriteGuard::downgrade_map(threads, |threads| {
                        threads.get(&thread_id).unwrap()
                    })
                }
            },
        )
    }

    /// Get or create a [`PinnedEventsCache`].
    ///
    /// [`PinnedEventsCache`]: pinned_events::PinnedEventsCache
    pub async fn pinned_events(&self) -> Result<&pinned_events::PinnedEventsCache> {
        self.pinned_events
            .get_or_try_init(|| {
                pinned_events::PinnedEventsCache::new(
                    self.room.weak_room(),
                    self.room.own_user_id().clone(),
                    self.internals.room_version_rules.clone(),
                    self.internals.linked_chunk_update_sender.clone(),
                    &self.internals.state,
                )
            })
            .await
    }

    /// Get or create a [`EventFocusedCache`].
    ///
    /// [`EventFocusedCache`]: event_focused::EventFocusedCache
    pub async fn event_focused(
        &self,
        event_id: OwnedEventId,
        thread_mode: event_focused::EventFocusThreadMode,
        number_of_initial_events: u16,
    ) -> Result<
        OwnedRwLockReadGuard<
            HashMap<event_focused::EventFocusedCacheKey, event_focused::EventFocusedCache>,
            event_focused::EventFocusedCache,
        >,
    > {
        let key = event_focused::EventFocusedCacheKey { focused_event_id: event_id, thread_mode };

        Ok(
            match OwnedRwLockWriteGuard::try_downgrade_map(
                self.event_focused.clone().write_owned().await,
                |event_focused_caches| event_focused_caches.get(&key),
            ) {
                // Event-focused cache exists.
                Ok(locked_cache) => locked_cache,
                // Event-focused cache does not exist, let's create it.
                Err(mut event_focused_caches) => {
                    let cache = event_focused::EventFocusedCache::new(
                        self.room.weak_room().clone(),
                        key.clone(),
                        &self.internals.state,
                        self.internals.linked_chunk_update_sender.clone(),
                    )
                    .await?;
                    cache.start_from(number_of_initial_events, thread_mode).await?;

                    event_focused_caches.insert(key.clone(), cache);

                    OwnedRwLockWriteGuard::downgrade_map(
                        event_focused_caches,
                        |event_focused_caches| event_focused_caches.get(&key).unwrap(),
                    )
                }
            },
        )
    }

    /// Update all the event caches with a [`JoinedRoomUpdate`].
    pub(super) async fn handle_joined_room_update(&self, updates: JoinedRoomUpdate) -> Result<()> {
        let Self { room, threads: _, pinned_events, event_focused, threads_update_lock, internals } =
            &self;
        let _threads_update_guard = threads_update_lock.lock().await;

        // This method will compute a `JoinedRoomUpdate` for each cache. The
        // game is to avoid cloning useless data or to clone as few data as
        // possible. That's a fun game.
        let JoinedRoomUpdate {
            // Read receipts are computed by the Event Cache, see
            // [`read_receipts`], we don't need the server value.
            unread_notifications: _,
            // State-events are not stored in the Event Cache.
            state: _,

            // Extract the original timeline and ephemeral events as timeline
            // will be used by all caches, and ephemeral events by the room and
            // thread caches.
            timeline: original_timeline,
            ephemeral: original_ephemeral,

            // Extract other data, only useful for the room cache.
            account_data,
            ambiguity_changes,
            avatar_changes,
        } = updates;

        // Deserialize ephemeral events and group their read receipts, in a
        // single pass.
        let EphemeralEvents {
            room_read_receipts,
            own_room_read_receipts,
            thread_read_receipts,
            own_thread_read_receipts,
        } = EphemeralEvents::from_sync(room.own_user_id(), original_ephemeral);
        let has_own_thread_read_receipts = own_thread_read_receipts.is_empty().not();

        // Threads are aggregated before the room handles this sync, while a
        // redaction's target still says which thread it's part of.
        let timeline_and_read_receipts_for_threads = {
            // To aggregate the timelines for threads, we need to lookup in
            // the room cache and the thread caches. We acquire a read lock
            // over all the caches, and select the room cache and thread
            // cache' states.
            let all_states_lock = states::CacheStateLock::new(
                states::selectors::AllStatesSelector::new(room.room_id().to_owned()),
                self.internals.state.clone(),
            );
            let all_states = all_states_lock.read().await?;

            aggregator::aggregate_timeline_and_read_receipts_for_threads(
                &original_timeline,
                own_thread_read_receipts,
                all_states.threads(),
                all_states.room(),
                &internals.room_version_rules.redaction,
            )
            .await?
        };

        // Room.
        {
            room.handle_joined_room_update(
                original_timeline.clone(),
                own_room_read_receipts,
                account_data,
                ambiguity_changes,
                avatar_changes,
            )
            .await?;

            // The room keeps track of the unread mentions in its threads.
            if has_own_thread_read_receipts {
                room.update_read_receipts().await?;
            }

            // Broadcast the read receipts, regardless of their user ids. These
            // will be later handled by other components, like the timeline.
            if let Some(event) = room_read_receipts {
                room.update_sender()
                    .send(RoomEventCacheUpdate::AddReadReceiptEvent { event }, None);
            }
        }

        // Threads.
        {
            for (thread_id, (timeline, read_receipts)) in timeline_and_read_receipts_for_threads {
                // Update the thread summary if and only if there are new
                // events.
                let has_new_timeline_events = timeline.events.is_empty().not();

                if has_new_timeline_events.not() && read_receipts.is_none() {
                    // There are no timeline or own read receipt updates, so
                    // there is nothing to do.
                    continue;
                }

                let thread = self.thread(thread_id).await?;
                thread.handle_joined_room_update(timeline, read_receipts).await?;

                if has_new_timeline_events
                    && let Some(new_thread_summary) = thread.update_thread_summary().await?
                {
                    room.update_thread_summary(thread.thread_id(), new_thread_summary)?;
                }
            }

            // Broadcast the thread read receipts unconditionally, after the
            // timeline updates have been sent. A thread without a
            // cache has no subscribers, so there is no need to
            // create one.
            if !thread_read_receipts.is_empty() {
                let threads = self.threads.read().await;

                for (thread_id, event) in thread_read_receipts {
                    if let Some(thread) = threads.get(&thread_id) {
                        thread
                            .update_sender()
                            .send(ThreadEventCacheUpdate::AddReadReceiptEvent { event }, None);
                    }
                }
            }
        }

        // Pinned-events.
        if let Some(pinned_events) = pinned_events.get() {
            let timeline = aggregator::aggregate_timeline_for_pinned_events(
                &original_timeline,
                &pinned_events.state().read().await?.current_event_ids(),
                &internals.room_version_rules.redaction,
            );

            pinned_events.handle_joined_room_update(timeline).await?;
        }

        // Event-focused.
        {
            // An event-focused cache isn't listening to live update.
            // Consequently, it is not interested by this kind of update.
            let _ = event_focused;
        }

        Ok(())
    }

    /// Keep anything else from adding events to the room's threads.
    async fn lock_threads_update(&self) -> MutexGuard<'_, ()> {
        self.threads_update_lock.lock().await
    }

    /// Sort the events that a back-pagination found in a gap of the room into
    /// its threads, since they missed these events too.
    ///
    /// `gap_events` are from newest to oldest, like the response.
    ///
    /// This must be called before the room handles the events, while a
    /// redaction's target still says which thread it's part of. The result also
    /// includes the in-thread events after the gap, so that each thread can put
    /// them in the right order.
    async fn aggregate_gap_events_for_threads(
        &self,
        gap_token: &str,
        gap_events: &[Event],
    ) -> Result<HashMap<OwnedEventId, Vec<Event>>> {
        let all_states_lock = states::CacheStateLock::new(
            states::selectors::AllStatesSelector::new(self.room.room_id().to_owned()),
            self.internals.state.clone(),
        );
        let all_states = all_states_lock.read().await?;

        let Some(room_state) = all_states.room().filter(|room| room.enabled_thread_support) else {
            return Ok(HashMap::new());
        };

        let timeline = {
            let mut events_after_gap = Vec::new();
            let mut chunks = room_state.room_linked_chunk().rchunks();

            // Without anything before the gap, these events are only older
            // history.
            let is_gap_in_known_history = loop {
                let Some(chunk) = chunks.next() else { break false };

                match chunk.content() {
                    ChunkContent::Items(events) => events_after_gap.extend(events.iter().rev()),
                    ChunkContent::Gap(gap) => {
                        break gap.token == gap_token
                            && (chunk.lazy_previous().is_some() || chunks.next().is_some());
                    }
                }
            };

            if !is_gap_in_known_history {
                return Ok(HashMap::new());
            }

            Timeline {
                limited: false,
                prev_batch: None,
                events: gap_events
                    .iter()
                    .rev()
                    .chain(events_after_gap.into_iter().rev())
                    .cloned()
                    .collect(),
            }
        };

        let timelines = aggregator::aggregate_timeline_and_read_receipts_for_threads(
            &timeline,
            BTreeMap::new(),
            all_states.threads(),
            all_states.room(),
            &self.internals.room_version_rules.redaction,
        )
        .await?;

        let gap_event_ids =
            gap_events.iter().filter_map(|event| event.event_id()).collect::<HashSet<_>>();
        let all_event_ids = timeline
            .events
            .iter()
            .filter_map(|event| event.event_id().map(ToOwned::to_owned))
            .collect::<Vec<_>>();
        let mut events_by_thread = HashMap::new();

        for (thread_id, (thread_timeline, _read_receipts)) in timelines {
            let mut event_ids = thread_timeline
                .events
                .iter()
                .filter_map(|event| event.event_id().map(ToOwned::to_owned))
                .collect::<HashSet<_>>();

            if !event_ids.iter().any(|event_id| gap_event_ids.contains(&**event_id)) {
                continue;
            }

            // The thread may have more events from after the gap, which don't
            // say which thread they're part of anymore.
            let linked_chunk_id = LinkedChunkId::Thread(self.room.room_id(), &thread_id);
            event_ids.extend(
                all_states
                    .store
                    .filter_duplicated_events(linked_chunk_id, all_event_ids.clone())
                    .await?
                    .into_iter()
                    .map(|(event_id, _position)| event_id),
            );

            let events = timeline
                .events
                .iter()
                .filter(|event| {
                    event.event_id().is_some_and(|event_id| event_ids.contains(event_id))
                })
                .cloned()
                .collect();
            events_by_thread.insert(thread_id, events);
        }

        Ok(events_by_thread)
    }

    /// Add the events from [`Self::aggregate_gap_events_for_threads`] to their
    /// threads.
    ///
    /// `remaining_gap_token` is the token for what's left of the gap, if any.
    async fn handle_gap_events_for_threads(
        &self,
        events_by_thread: HashMap<OwnedEventId, Vec<Event>>,
        remaining_gap_token: Option<String>,
    ) -> Result<()> {
        for (thread_id, events) in events_by_thread {
            let thread = self.thread(thread_id).await?;
            let timeline = Timeline {
                limited: remaining_gap_token.is_some(),
                prev_batch: remaining_gap_token.clone(),
                events,
            };

            thread.handle_joined_room_update(timeline, MaybeReceiptEventContent::none()).await?;

            if let Some(new_thread_summary) = thread.update_thread_summary().await? {
                self.room.update_thread_summary(thread.thread_id(), new_thread_summary)?;
            }
        }

        Ok(())
    }

    /// Update all the event caches with a [`LeftRoomUpdate`].
    pub(super) async fn handle_left_room_update(&self, updates: LeftRoomUpdate) -> Result<()> {
        let Self { room, threads: _, pinned_events, event_focused, threads_update_lock, internals } =
            &self;
        let _threads_update_guard = threads_update_lock.lock().await;

        // This method will compute a `JoinedRoomUpdate` for each cache. The
        // game is to avoid cloning useless data or to clone as few data as
        // possible. That's a fun game.
        let LeftRoomUpdate {
            // State-events are not stored in the Event Cache.
            state: _,
            // Account data are not used by any cache.
            account_data: _,

            // Extract the original timeline as it's going to be used by all caches.
            timeline: original_timeline,

            // Extract other data, only useful for the room cache.
            ambiguity_changes,
        } = updates;

        // Threads are aggregated before the room handles this sync, while a
        // redaction's target still says which thread it's part of.
        let timeline_and_read_receipts_for_threads = {
            // To aggregate the timelines for threads, we need to lookup in
            // the room cache and the thread caches. We acquire a read lock
            // over all the caches, and select the room cache and thread
            // cache' states.
            let all_caches_states_lock = states::CacheStateLock::new(
                states::selectors::AllStatesSelector::new(room.room_id().to_owned()),
                self.internals.state.clone(),
            );
            let all_caches_states = all_caches_states_lock.read().await?;

            aggregator::aggregate_timeline_and_read_receipts_for_threads(
                &original_timeline,
                BTreeMap::new(),
                all_caches_states.threads(),
                all_caches_states.room(),
                &internals.room_version_rules.redaction,
            )
            .await?
        };

        // Room.
        {
            room.handle_left_room_update(original_timeline.clone(), ambiguity_changes).await?;
        }

        // Threads.
        {
            for (thread_id, (timeline, _read_receipts)) in timeline_and_read_receipts_for_threads {
                let thread = self.thread(thread_id).await?;
                thread.handle_left_room_update(timeline).await?;
            }
        }

        // Pinned-events.
        if let Some(pinned_events) = pinned_events.get() {
            let timeline = aggregator::aggregate_timeline_for_pinned_events(
                &original_timeline,
                &pinned_events.state().read().await?.current_event_ids(),
                &internals.room_version_rules.redaction,
            );

            pinned_events.handle_left_room_update(timeline).await?;
        }

        // Event-focused.
        {
            // An event-focused cache isn't listening to live update.
            // Consequently, it is not interested by this kind of update.
            let _ = event_focused;
        }

        Ok(())
    }

    /// Get all in-memory events from all the event caches managed by this
    /// [`Caches`].
    ///
    /// Events can be duplicated if present in different event caches.
    #[cfg(feature = "e2e-encryption")]
    pub async fn all_in_memory_events(&self) -> Result<impl Iterator<Item = Event>> {
        // We have to fetch events from all the caches.
        //
        // The room cache contains all the room events + the thread events + the
        // pinned-events.
        let mut events = self.room.events().await?;

        // The last cache is the events from the event-focused cache.
        {
            let event_focused = self.event_focused.read().await;

            for event_focused in event_focused.values() {
                events.extend(event_focused.events().await?);
            }
        }

        Ok(events.into_iter())
    }

    /// Get all the events of this room saved in the store.
    #[cfg(feature = "experimental-search")]
    pub async fn stored_events(&self) -> Result<Vec<Event>> {
        let state = self.internals.state.read().await?;
        Ok(state.store.get_room_events(self.room.room_id(), None, None).await?)
    }

    /// Get all events that were encrypted with any of the given room keys from
    /// all the event caches managed by this [`Caches`].
    ///
    /// The `event_type` represents the type of the event to filter by. The
    /// `session_ids` represent the unique IDs of the room keys that were used
    /// to encrypt the events.
    ///
    /// Events can be duplicated if present in different event caches.
    #[cfg(feature = "e2e-encryption")]
    pub async fn all_events_by_sessions(
        &self,
        event_type: Option<&str>,
        session_ids: &BTreeSet<String>,
    ) -> Result<impl Iterator<Item = Event>> {
        // All caches store their events in the store except one. Let's start by
        // looking inside the store.
        let mut events = {
            let state = self.internals.state.read().await?;

            state
                .store
                .get_room_events_by_sessions(self.room.room_id(), event_type, session_ids)
                .await?
        };

        // The only cache to not store its events is the event-focused cache.
        // Its events only live in memory.
        {
            let event_focused = self.event_focused.read().await;

            for event_focused in event_focused.values() {
                events.extend(
                    event_focused
                        .events()
                        .await?
                        .into_iter()
                        .filter(|event| {
                            event_type.is_none() || event_type == event.kind.event_type().as_deref()
                        })
                        .filter(|event| {
                            event.kind.session_id().is_some_and(|id| session_ids.contains(id))
                        }),
                );
            }
        }

        Ok(events.into_iter())
    }
}

/// A diff update for an event cache timeline represented as a vector.
#[derive(Clone, Debug)]
pub struct TimelineVectorDiffs {
    /// New vector diff for the thread timeline.
    pub diffs: Vec<VectorDiff<Event>>,
    /// The origin that triggered this update.
    pub origin: EventsOrigin,
}

/// An enum representing where an event has been found.
#[derive(Debug)]
pub(super) enum EventLocation {
    /// Event lives in memory (and likely in the store!).
    Memory(Position),

    /// Event lives in the store only, it has not been loaded in memory yet.
    Store,
}
