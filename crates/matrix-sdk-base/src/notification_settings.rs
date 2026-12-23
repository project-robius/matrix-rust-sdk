// Copyright 2024 The Matrix.org Foundation C.I.C.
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
// See the License for that specific language governing permissions and
// limitations under the License.

//! Some shared types about notification settings.

use ruma::push::{Action, ConditionalPushRule, PushCondition, Ruleset, ScalarJsonValue};
use serde::{Deserialize, Serialize};

/// Enum representing the push notification modes for a room.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum RoomNotificationMode {
    /// Receive notifications for all messages.
    AllMessages,
    /// Receive notifications for mentions and keywords only.
    MentionsAndKeywordsOnly,
    /// Do not receive any notifications.
    Mute,
}

/// Whether this push rule has the homeserver push every encrypted event, like
/// the one that [MSC4028] adds.
///
/// The homeserver can't tell whether an encrypted event mentions the user, for
/// example. With such a rule, clients find that out themselves: they decrypt
/// each event and go by the other push rules.
///
/// [MSC4028]: https://github.com/matrix-org/matrix-spec-proposals/pull/4028
pub fn is_push_rule_for_encrypted_events(rule: &ConditionalPushRule) -> bool {
    let is_for_encrypted_events = match rule.conditions.as_slice() {
        [PushCondition::EventMatch(condition)] => {
            condition.key == "type" && condition.pattern == "m.room.encrypted"
        }
        [PushCondition::EventPropertyIs(condition)] => {
            condition.key == "type"
                && matches!(&condition.value, ScalarJsonValue::String(value) if value == "m.room.encrypted")
        }
        _ => false,
    };

    is_for_encrypted_events && rule.actions.iter().any(Action::should_notify)
}

/// Remove the push rules that only have the homeserver push every encrypted
/// event, before a client goes by the others.
///
/// To a client, such a rule only applies to the events that it can't decrypt,
/// which would then all notify, even in a room where only mentions do.
pub fn remove_push_rules_for_encrypted_events(push_rules: &mut Ruleset) {
    push_rules.override_.retain(|rule| !is_push_rule_for_encrypted_events(rule));
}
