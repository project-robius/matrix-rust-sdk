use std::sync::Arc;

use assert_matches::assert_matches;
use fakes::{edit_at, encrypted, end_at, poll_a2, poll_id, start_at, vote_at};
use itertools::Itertools as _;
use matrix_sdk::deserialized_responses::{TimelineEvent, VerificationLevel, VerificationState};
use matrix_sdk_base::store::QueueWedgeError;
use matrix_sdk_test::{User, async_test, event_factory::EventFactory};
use ruma::{
    EventId, OwnedEventId, event_id,
    events::{
        AnyMessageLikeEventContent,
        poll::{
            unstable_end::UnstablePollEndEventContent,
            unstable_start::{
                NewUnstablePollStartEventContent, ReplacementUnstablePollStartEventContent,
                UnstablePollStartContentBlock, UnstablePollStartEventContent,
            },
        },
    },
    server_name,
};
use strass::assert_let;

use crate::timeline::{
    EventSendState, EventTimelineItem, TimelineDetails, TimelineEventItemId,
    event_item::PollState,
    tests::{TestRoomDataProvider, TestTimeline, TestTimelineBuilder},
};

/// A time in the year 2100, for servers whose clock is ahead of ours.
const FUTURE: u64 = 4_102_444_800_000;

#[async_test]
async fn test_poll_is_displayed() {
    let timeline = TestTimeline::new().await;

    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let poll_state = timeline.poll_state().await;

    assert_poll_start_eq(&poll_state.poll_start, &fakes::poll_a());
    assert!(poll_state.response_data.is_empty());
}

#[async_test]
async fn test_edited_poll_is_displayed() {
    let timeline = TestTimeline::new().await;

    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let event = timeline.poll_event().await;
    let event_id = event.event_id().unwrap();
    timeline.send_poll_edit(User::Alice, event_id, fakes::poll_b()).await;
    let poll_state = event.content().as_poll().unwrap();
    let edited_poll_state = timeline.poll_state().await;

    assert_poll_start_eq(&poll_state.poll_start, &fakes::poll_a());
    assert_poll_start_eq(&edited_poll_state.poll_start, &fakes::poll_b());
    assert!(!poll_state.has_been_edited);
    assert!(edited_poll_state.has_been_edited);
}

#[async_test]
async fn test_voting_adds_the_vote_to_the_results() {
    let timeline = TestTimeline::new().await;
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let poll_id = timeline.poll_event().await.event_id().unwrap().to_owned();

    // Alice votes
    timeline.send_poll_response(User::Alice, vec!["id_up"], &poll_id).await;
    let results = timeline.poll_state().await.results();

    assert_eq!(results.votes["id_up"], &[User::Alice]);
    assert!(results.end_time.is_none());
}

#[async_test]
async fn test_ending_a_poll_sets_end_time_to_results() {
    let timeline = TestTimeline::new().await;
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let poll_id = timeline.poll_event().await.event_id().unwrap().to_owned();

    // Poll finishes
    timeline.send_poll_end(User::Alice, "ENDED", &poll_id).await;
    let results = timeline.poll_state().await.results();

    assert!(results.end_time.is_some());
}

#[async_test]
async fn test_only_the_last_vote_from_a_user_is_counted() {
    let timeline = TestTimeline::new().await;
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let poll_id = timeline.poll_event().await.event_id().unwrap().to_owned();

    // Alice votes
    timeline.send_poll_response(User::Alice, vec!["id_up"], &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert_eq!(results.votes["id_up"], &[User::Alice]);

    // Alice changes her mind and votes again
    timeline.send_poll_response(User::Alice, vec!["id_down"], &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert_eq!(results.votes["id_down"], &[User::Alice]);
}

#[async_test]
async fn test_votes_after_end_are_discarded() {
    let timeline = TestTimeline::new().await;
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let poll_id = timeline.poll_event().await.event_id().unwrap().to_owned();

    // Poll finishes
    timeline.send_poll_end(User::Alice, "ENDED", &poll_id).await;

    // Alice votes but it's too late, her vote won't count
    timeline.send_poll_response(User::Alice, vec!["id_up"], &poll_id).await;
    let results = timeline.poll_state().await.results();
    for votes in results.votes.values() {
        assert!(votes.is_empty());
    }
}

#[async_test]
async fn test_multiple_end_events_are_discarded() {
    let timeline = TestTimeline::new().await;
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let poll_id = timeline.poll_event().await.event_id().unwrap().to_owned();

    // Poll finishes
    timeline.send_poll_end(User::Alice, "ENDED", &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert!(results.end_time.is_some());

    let first_end_time = results.end_time.unwrap();

    // Another poll end event arrives, but it should be discarded and therefore
    // the poll's end time should not change
    timeline.send_poll_end(User::Alice, "ENDED", &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert_eq!(results.end_time.unwrap(), first_end_time);
}

#[async_test]
async fn test_a_somewhat_complex_voting_session_yields_the_expected_outcome() {
    let timeline = TestTimeline::new().await;
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;
    let poll_id = timeline.poll_event().await.event_id().unwrap().to_owned();

    // Alice votes
    timeline.send_poll_response(User::Alice, vec!["id_up"], &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert_eq!(results.votes["id_up"], &[User::Alice]);

    // Now Bob also votes
    timeline.send_poll_response(User::Bob, vec!["id_up"], &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert_eq!(results.votes["id_up"], &[User::Alice, User::Bob]);

    // Alice changes her mind and votes again
    timeline.send_poll_response(User::Alice, vec!["id_down"], &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert_eq!(results.votes["id_up"], &[User::Bob]);
    assert_eq!(results.votes["id_down"], &[User::Alice]);

    // Poll finishes
    timeline.send_poll_end(User::Alice, "ENDED", &poll_id).await;

    // Now Bob also changes his mind but it's too late, his vote won't count
    timeline.send_poll_response(User::Bob, vec!["id_down"], &poll_id).await;
    let results = timeline.poll_state().await.results();
    assert_eq!(results.votes["id_up"], &[User::Bob]);
    assert_eq!(results.votes["id_down"], &[User::Alice]);
}

#[async_test]
async fn test_events_received_before_start_are_not_lost() {
    let timeline = TestTimeline::new().await;
    let poll_id: OwnedEventId = EventId::new_v1(server_name!("dummy.server"));

    // Alice votes
    timeline.send_poll_response(User::Alice, vec!["0"], &poll_id).await;

    // Now Bob also votes
    timeline.send_poll_response(User::Bob, vec!["0"], &poll_id).await;

    // Alice changes her mind and votes again
    timeline.send_poll_response(User::Alice, vec!["1"], &poll_id).await;

    // Poll finishes
    timeline.send_poll_end(User::Alice, "ENDED", &poll_id).await;

    // Now the start event arrives
    let start_ev = poll_a2(&timeline.factory).sender(User::Alice).event_id(&poll_id);
    timeline.handle_live_event(start_ev).await;

    // Now Bob votes again but his vote won't count
    timeline.send_poll_response(User::Bob, vec!["1"], &poll_id).await;

    let results = timeline.poll_state().await.results();
    assert_eq!(results.votes["0"], &[User::Bob]);
    assert_eq!(results.votes["1"], &[User::Alice]);
}

#[async_test]
async fn test_adding_response_doesnt_clear_latest_json_edit() {
    let timeline = TestTimeline::new().await;

    // Alice sends the poll.
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;

    // Alice edits the poll.
    let poll_item = timeline.poll_event().await;
    let poll_id = poll_item.event_id().unwrap();
    timeline.send_poll_edit(User::Alice, poll_id, fakes::poll_b()).await;
    // Sanity check: the poll has a latest edit JSON.
    assert!(timeline.event_items().await[0].latest_edit_json().is_some());

    // Now Bob also votes
    timeline.send_poll_response(User::Bob, vec!["0"], poll_id).await;

    // The poll still has a latest edit JSON.
    assert!(timeline.event_items().await[0].latest_edit_json().is_some());
}

#[async_test]
async fn test_ending_poll_doesnt_clear_latest_json_edit() {
    let timeline = TestTimeline::new().await;

    // Alice sends the poll.
    timeline.send_poll_start(User::Alice, fakes::poll_a()).await;

    let poll_item = timeline.poll_event().await;
    let poll_id = poll_item.event_id().unwrap();

    // Alice edits the poll.
    timeline.send_poll_edit(User::Alice, poll_id, fakes::poll_b()).await;
    // Sanity check: the poll has a latest edit JSON.
    assert!(timeline.event_items().await[0].latest_edit_json().is_some());

    // Now the poll is ended.
    timeline.send_poll_end(User::Alice, "ended", poll_id).await;

    // The poll still has a latest edit JSON.
    assert!(timeline.event_items().await[0].latest_edit_json().is_some());
}

#[async_test]
async fn test_poll_contains_relations() {
    let timeline = TestTimeline::new().await;

    let thread_root_id = event_id!("$thread_root");
    let in_reply_to_id = event_id!("$in_reply_to");

    let poll_start = poll_a2(&timeline.factory)
        .in_thread(thread_root_id, in_reply_to_id)
        .sender(User::Alice)
        .event_id(event_id!("$poll"));

    timeline.handle_live_event(poll_start).await;

    let poll = timeline.event_items().await[0].clone();

    assert_eq!(poll.content().thread_root(), Some(thread_root_id.to_owned()));

    assert_let!(Some(details) = poll.content().in_reply_to());
    assert_eq!(details.event_id, in_reply_to_id);
}

#[async_test]
async fn test_edits_count_until_a_poll_ends() {
    let timeline = TestTimeline::new().await;

    timeline
        .check_in_any_order(
            [
                start_at(1),
                edit_at(2, User::Alice, "Old?"),
                edit_at(3, User::Alice, "In time?"),
                end_at(3, User::Alice),
                edit_at(4, User::Alice, "Too late?"),
            ],
            |item| {
                assert_poll(item, "In time?", Some(3));
                let edit = item.latest_edit_json().unwrap().deserialize().unwrap();
                assert_eq!(edit.event_id(), "$In time?");
            },
        )
        .await;
}

#[async_test]
async fn test_edits_after_the_end_of_a_poll_dont_count() {
    let timeline = TestTimeline::new().await;

    let unverified = VerificationState::Unverified(VerificationLevel::UnverifiedIdentity);

    timeline
        .check_in_any_order(
            [
                encrypted(start_at(1), VerificationState::Verified),
                end_at(2, User::Alice),
                encrypted(edit_at(3, User::Alice, "Too late?"), unverified.clone()),
                encrypted(edit_at(4, User::Alice, "Even later?"), unverified),
            ],
            |item| {
                assert_poll(item, "Original?", Some(2));
                let poll = item.content().as_poll().unwrap();
                assert_eq!(poll.fallback_text().unwrap(), "Original fallback");
                assert!(item.latest_edit_json().is_none());
                let encryption_info = item.encryption_info().unwrap();
                assert_eq!(encryption_info.verification_state, VerificationState::Verified);
            },
        )
        .await;
}

#[async_test]
async fn test_the_earliest_end_of_a_poll_counts() {
    let timeline = TestTimeline::new().await;
    let f = &timeline.factory;

    timeline
        .check_in_any_order(
            [
                start_at(1),
                edit_at(2, User::Alice, "Edited?"),
                vote_at(3, User::Bob),
                end_at(3, User::Alice),
                end_at(4, User::Alice),
                f.reaction(poll_id(), "👍").sender(User::Bob).into_event(),
            ],
            |item| {
                assert_poll(item, "Edited?", Some(3));
                let results = item.content().as_poll().unwrap().results();
                assert_eq!(results.votes["0"], [User::Bob]);
                assert!(item.reactions().contains_key("👍"));
            },
        )
        .await;
}

#[async_test]
async fn test_only_the_creator_and_moderators_can_end_a_poll() {
    let provider = TestRoomDataProvider::default().with_moderator(User::Carol);
    let timeline = TestTimelineBuilder::new().provider(provider).build().await;

    let start = start_at(1);
    let bobs_end = end_at(2, User::Bob);
    let edit = edit_at(3, User::Alice, "Edited?");
    let carols_end = end_at(4, User::Carol);
    let late_edit = edit_at(5, User::Alice, "Edited again?");
    let alices_end = end_at(6, User::Alice);

    // Bob can't end Alice's poll.
    timeline
        .check_in_any_order([start.clone(), bobs_end.clone(), edit.clone()], |item| {
            assert_poll(item, "Edited?", None);
        })
        .await;

    // But Carol and Alice can.
    timeline
        .check_in_any_order([start, bobs_end, edit, carols_end, late_edit, alices_end], |item| {
            assert_poll(item, "Edited?", Some(4));
        })
        .await;
}

#[async_test]
async fn test_invalid_poll_edit_doesnt_hide_a_valid_one() {
    let timeline = TestTimeline::new().await;

    timeline
        .check_in_any_order(
            [
                start_at(1),
                // Of two edits at the same time, the one with the larger event ID
                // is more recent.
                edit_at(2, User::Alice, "A?"),
                edit_at(2, User::Alice, "B?"),
                // Only Alice can edit her own poll.
                edit_at(3, User::Bob, "Hijacked?"),
            ],
            |item| assert_poll(item, "B?", None),
        )
        .await;
}

#[async_test]
async fn test_bundled_poll_edit_counts_until_the_poll_ends() {
    let timeline = TestTimeline::new().await;
    let f = &timeline.factory;

    for (edit_timestamp, expected_question) in [(3, "Edited?"), (4, "Original?")] {
        let start = f
            .poll_start("Original fallback", "Original?", vec!["Yes", "No"])
            .sender(User::Alice)
            .event_id(poll_id())
            .server_ts(1)
            .with_bundled_edit(
                f.poll_edit(poll_id(), "Edited?", vec!["Yes", "No"])
                    .sender(User::Alice)
                    .server_ts(edit_timestamp),
            )
            .into_event();

        timeline
            .check_in_any_order([start, end_at(3, User::Alice)], |item| {
                assert_poll(item, expected_question, Some(3));
            })
            .await;
    }
}

#[async_test]
async fn test_deleted_end_of_a_poll_doesnt_count() {
    let timeline = TestTimeline::new().await;
    let f = &timeline.factory;

    let first_end = end_at(2, User::Alice);
    let first_end_id = first_end.event_id().unwrap().to_owned();
    timeline.handle_live_event(start_at(1)).await;
    timeline.handle_live_event(first_end).await;
    timeline.handle_live_event(edit_at(3, User::Alice, "Edited?")).await;
    timeline.handle_live_event(end_at(4, User::Alice)).await;
    assert_poll(&timeline.poll_event().await, "Original?", Some(2));

    // While our own redaction of the first end is pending, the second counts.
    let txn_id = timeline.handle_local_redaction(first_end_id.clone(), None).await;
    assert_poll(&timeline.poll_event().await, "Edited?", Some(4));

    // If we cancel it, the first one counts again.
    assert!(timeline.controller.discard_local_echo(&txn_id).await);
    assert_poll(&timeline.poll_event().await, "Original?", Some(2));

    // The server has redacted both of them.
    timeline.handle_live_event(f.redaction(&*first_end_id).sender(User::Alice)).await;
    assert_poll(&timeline.poll_event().await, "Edited?", Some(4));
    timeline.handle_live_event(f.redaction(event_id!("$end4")).sender(User::Alice)).await;
    assert_poll(&timeline.poll_event().await, "Edited?", None);

    // The same goes for the edit.
    timeline.handle_live_event(f.redaction(event_id!("$Edited?")).sender(User::Alice)).await;
    assert_poll(&timeline.poll_event().await, "Original?", None);
}

#[async_test]
async fn test_own_pending_edit_is_too_late_for_an_ended_poll() {
    for server_time in [0, FUTURE] {
        let timeline = TestTimeline::new().await;
        let txn_id = timeline.handle_local_event(local_poll_edit("Pending?")).await;

        // It counts while the poll is running.
        let start = start_at(server_time + 1);
        let edit = edit_at(server_time + 2, User::Alice, "In time?");
        timeline
            .check_in_any_order([start.clone(), edit.clone()], |item| {
                assert_poll(item, "Pending?", None);
                assert_matches!(item.edit_send_state(), Some(EventSendState::NotSentYet { .. }));
            })
            .await;

        // But the server will only receive it after this end.
        let end_time = server_time + 3;
        timeline
            .check_in_any_order([start, edit, end_at(end_time, User::Alice)], |item| {
                assert_poll(item, "In time?", Some(end_time));
                assert_matches!(item.edit_send_state(), Some(EventSendState::NotSentYet { .. }));
            })
            .await;

        // It can still fail and be cancelled.
        let error = QueueWedgeError::GenericApiError { msg: "nope".to_owned() };
        let send_state = EventSendState::SendingFailed {
            error: Arc::new(matrix_sdk::Error::SendQueueWedgeError(Box::new(error))),
            is_recoverable: false,
        };
        timeline.controller.update_event_send_state(&txn_id, send_state).await;
        let item = timeline.poll_event().await;
        assert_poll(&item, "In time?", Some(end_time));
        assert_matches!(item.edit_send_state(), Some(EventSendState::SendingFailed { .. }));

        assert!(timeline.controller.discard_local_echo(&txn_id).await);
        let item = timeline.poll_event().await;
        assert_poll(&item, "In time?", Some(end_time));
        assert_matches!(item.edit_send_state(), None);

        // Or the server has received it.
        let txn_id = timeline.handle_local_event(local_poll_edit("Too late?")).await;
        let remote_echo = edit_at(server_time + 4, User::Alice, "Too late?");
        let event_id = remote_echo.event_id().unwrap().to_owned();
        let send_state = EventSendState::Sent { event_id };
        timeline.controller.update_event_send_state(&txn_id, send_state).await;
        timeline.handle_live_event(remote_echo).await;
        let item = timeline.poll_event().await;
        assert_poll(&item, "In time?", Some(end_time));
        assert_matches!(item.edit_send_state(), None);
    }
}

#[async_test]
async fn test_own_pending_end_of_a_poll_is_later_than_its_edits() {
    for server_time in [0, FUTURE] {
        let timeline = TestTimeline::new().await;
        let start = start_at(server_time + 1);
        let edit = edit_at(server_time + 2, User::Alice, "Edited?");
        let txn_id = timeline.handle_local_event(local_poll_end()).await;

        timeline
            .check_in_any_order([start, edit], |item| {
                let results = item.content().as_poll().unwrap().results();
                assert_eq!(results.question, "Edited?");
                assert!(results.end_time.is_some());
            })
            .await;

        // If it's cancelled, the poll continues.
        assert!(timeline.controller.discard_local_echo(&txn_id).await);
        assert_poll(&timeline.poll_event().await, "Edited?", None);
    }
}

#[async_test]
async fn test_own_end_of_a_poll_gets_its_time_from_the_server() {
    for server_time in [0, FUTURE] {
        for is_remote_echo_first in [false, true] {
            let timeline = TestTimeline::new().await;
            timeline.handle_live_event(start_at(server_time + 1)).await;
            timeline.handle_local_event(local_poll_edit("Edited?")).await;
            let txn_id = timeline.handle_local_event(local_poll_end()).await;

            // The edit was sent first, so it's in time.
            let results = timeline.poll_state().await.results();
            assert_eq!(results.question, "Edited?");
            assert!(results.end_time.is_some());

            let end_time = server_time + 2;
            let remote_echo = end_at(end_time, User::Alice);
            let event_id = remote_echo.event_id().unwrap().to_owned();
            let send_state = EventSendState::Sent { event_id };
            if is_remote_echo_first {
                timeline.handle_live_event(remote_echo).await;
                timeline.controller.update_event_send_state(&txn_id, send_state).await;
            } else {
                timeline.controller.update_event_send_state(&txn_id, send_state).await;
                timeline.handle_live_event(remote_echo).await;
            }
            assert_eq!(end_time_of(&timeline.poll_event().await), Some(end_time));
        }
    }
}

#[async_test]
async fn test_replies_to_a_poll_dont_show_an_edit_after_its_end() {
    let timeline = TestTimeline::new().await;
    let f = &timeline.factory;

    timeline.handle_live_event(start_at(1)).await;
    timeline.handle_live_event(f.text_msg("Yes").sender(User::Bob).reply_to(poll_id())).await;

    for (event, expected_question) in [
        (edit_at(2, User::Alice, "In time?"), "In time?"),
        (edit_at(4, User::Alice, "Too late?"), "Too late?"),
        // This one arrives late.
        (end_at(3, User::Alice), "In time?"),
    ] {
        timeline.handle_live_event(event).await;

        let reply = timeline.event_items().await.remove(1);
        let in_reply_to = reply.content().in_reply_to().unwrap();
        assert_let!(TimelineDetails::Ready(poll) = in_reply_to.event);
        assert_eq!(poll.content.as_poll().unwrap().results().question, expected_question);
    }
}

#[async_test]
async fn test_dropped_poll_keeps_its_edits_and_ends() {
    let timeline = TestTimeline::new().await;
    let _dropped_items = timeline.controller.subscribe_to_dropped_items().await;

    timeline.handle_live_event(start_at(1)).await;
    timeline.handle_live_event(edit_at(2, User::Alice, "In time?")).await;
    timeline.handle_live_event(end_at(4, User::Alice)).await;
    timeline.controller.clear().await;
    assert!(timeline.event_items().await.is_empty());

    // New events are still compared with those from before.
    let item_id = TimelineEventItemId::EventId(poll_id().to_owned());
    for (event, end_time) in
        [(edit_at(5, User::Alice, "Too late?"), 4), (end_at(3, User::Alice), 3)]
    {
        timeline.handle_live_event(event).await;
        let item = timeline.controller.find_event(&item_id).await.unwrap();
        assert_poll(&item, "In time?", Some(end_time));
    }

    // Once the poll is back in the timeline, only those count that are too.
    timeline.handle_live_event(start_at(1)).await;
    assert_poll(&timeline.poll_event().await, "Original?", Some(3));
}

impl TestTimeline {
    async fn event_items(&self) -> Vec<EventTimelineItem> {
        self.controller.items().await.iter().filter_map(|item| item.as_event().cloned()).collect()
    }

    async fn poll_event(&self) -> EventTimelineItem {
        self.event_items().await[0].clone()
    }

    async fn poll_state(&self) -> PollState {
        self.event_items().await[0].content().as_poll().unwrap().clone()
    }

    /// Handles the given events in every order in which they can arrive, and
    /// checks the poll each time.
    async fn check_in_any_order<const N: usize>(
        &self,
        events: [TimelineEvent; N],
        check: impl Fn(&EventTimelineItem),
    ) {
        for order in (0..N).permutations(N) {
            println!("order of arrival: {order:?}");
            self.controller.clear().await;
            for index in order {
                self.handle_live_event(events[index].clone()).await;
            }
            check(&self.poll_event().await);
        }
    }

    async fn send_poll_start(&self, sender: User, content: UnstablePollStartContentBlock) {
        let event_content =
            UnstablePollStartEventContent::from(NewUnstablePollStartEventContent::new(content));
        self.handle_live_event(self.factory.event(event_content).sender(sender)).await;
    }

    async fn send_poll_response(&self, sender: User, answers: Vec<&str>, poll_id: &EventId) {
        self.handle_live_event(self.factory.poll_response(answers, poll_id).sender(sender)).await
    }

    async fn send_poll_end(&self, sender: User, text: &str, poll_id: &EventId) {
        self.handle_live_event(self.factory.poll_end(text, poll_id).sender(sender)).await
    }

    async fn send_poll_edit(
        &self,
        sender: User,
        original_id: &EventId,
        content: UnstablePollStartContentBlock,
    ) {
        let event_content = UnstablePollStartEventContent::from(
            ReplacementUnstablePollStartEventContent::new(content, original_id.to_owned()),
        );
        self.handle_live_event(self.factory.event(event_content).sender(sender)).await
    }
}

fn local_poll_edit(question: &str) -> AnyMessageLikeEventContent {
    let content = EventFactory::new().poll_edit(poll_id(), question, vec!["Yes", "No"]);
    AnyMessageLikeEventContent::UnstablePollStart(content.into_content().into())
}

fn local_poll_end() -> AnyMessageLikeEventContent {
    UnstablePollEndEventContent::new("ended", poll_id().to_owned()).into()
}

fn end_time_of(item: &EventTimelineItem) -> Option<u64> {
    item.content().as_poll().unwrap().results().end_time.map(|end_time| end_time.0.into())
}

/// Checks the question of the poll started with [`start_at`], and when it has
/// ended.
#[track_caller]
fn assert_poll(item: &EventTimelineItem, question: &str, end_time: Option<u64>) {
    let results = item.content().as_poll().unwrap().results();
    assert_eq!(results.question, question);
    assert_eq!(results.has_been_edited, question != "Original?");
    assert_eq!(end_time_of(item), end_time);
}

fn assert_poll_start_eq(a: &UnstablePollStartContentBlock, b: &UnstablePollStartContentBlock) {
    assert_eq!(a.question.text, b.question.text);
    assert_eq!(a.kind, b.kind);
    assert_eq!(a.max_selections, b.max_selections);
    assert_eq!(a.answers.len(), a.answers.len());
    a.answers.iter().zip(b.answers.iter()).all(|(a, b)| {
        assert_eq!(a.id, b.id);
        assert_eq!(a.text, b.text);
        true
    });
}

mod fakes {
    use std::{collections::BTreeMap, sync::Arc};

    use matrix_sdk::deserialized_responses::{
        AlgorithmInfo, EncryptionInfo, TimelineEvent, VerificationState,
    };
    use matrix_sdk_base::deserialized_responses::DecryptedRoomEvent;
    use matrix_sdk_test::{
        User,
        event_factory::{EventBuilder, EventFactory},
    };
    use ruma::{
        EventId, OwnedEventId, event_id,
        events::poll::{
            start::PollKind,
            unstable_start::{
                UnstablePollAnswer, UnstablePollAnswers, UnstablePollStartContentBlock,
                UnstablePollStartEventContent,
            },
        },
    };

    /// The ID of the poll that the functions below are about.
    pub fn poll_id() -> &'static EventId {
        event_id!("$poll")
    }

    /// Alice starts the poll.
    pub fn start_at(timestamp: u64) -> TimelineEvent {
        EventFactory::new()
            .poll_start("Original fallback", "Original?", vec!["Yes", "No"])
            .sender(User::Alice)
            .event_id(poll_id())
            .server_ts(timestamp)
            .into_event()
    }

    /// An edit of the poll, with the new question as event ID.
    pub fn edit_at(timestamp: u64, sender: User, question: &str) -> TimelineEvent {
        EventFactory::new()
            .poll_edit(poll_id(), question, vec!["Yes", "No"])
            .sender(sender)
            .event_id(OwnedEventId::try_from(format!("${question}")).unwrap())
            .server_ts(timestamp)
            .into_event()
    }

    /// A vote for the poll's first answer.
    pub fn vote_at(timestamp: u64, sender: User) -> TimelineEvent {
        EventFactory::new()
            .poll_response(vec!["0"], poll_id())
            .sender(sender)
            .server_ts(timestamp)
            .into_event()
    }

    /// An end of the poll, with its time as event ID.
    pub fn end_at(timestamp: u64, sender: User) -> TimelineEvent {
        EventFactory::new()
            .poll_end("ended", poll_id())
            .sender(sender)
            .event_id(OwnedEventId::try_from(format!("$end{timestamp}")).unwrap())
            .server_ts(timestamp)
            .into_event()
    }

    /// The same event in an encrypted room.
    pub fn encrypted(event: TimelineEvent, verification_state: VerificationState) -> TimelineEvent {
        let encryption_info = EncryptionInfo {
            sender: User::Alice.into(),
            sender_device: None,
            forwarder: None,
            algorithm_info: AlgorithmInfo::MegolmV1AesSha2 {
                curve25519_key: "123".to_owned(),
                sender_claimed_keys: BTreeMap::new(),
                session_id: None,
            },
            verification_state,
        };
        let event = DecryptedRoomEvent {
            event: event.into_raw().cast_unchecked(),
            encryption_info: Arc::new(encryption_info),
            unsigned_encryption_info: None,
        };
        TimelineEvent::from_decrypted(event, None)
    }

    pub fn poll_a2(f: &EventFactory) -> EventBuilder<UnstablePollStartEventContent> {
        f.poll_start("Up or down?", "Up or down?", vec!["Up", "Down"])
    }

    pub fn poll_a() -> UnstablePollStartContentBlock {
        let mut content = UnstablePollStartContentBlock::new(
            "Up or down?",
            UnstablePollAnswers::try_from(vec![
                UnstablePollAnswer::new("id_up", "Up"),
                UnstablePollAnswer::new("id_down", "Down"),
            ])
            .unwrap(),
        );
        content.kind = PollKind::Disclosed;
        content
    }

    pub fn poll_b() -> UnstablePollStartContentBlock {
        let mut content = UnstablePollStartContentBlock::new(
            "Left or right?",
            UnstablePollAnswers::try_from(vec![
                UnstablePollAnswer::new("id_left", "Left"),
                UnstablePollAnswer::new("id_right", "Right"),
            ])
            .unwrap(),
        );
        content.kind = PollKind::Disclosed;
        content
    }
}
