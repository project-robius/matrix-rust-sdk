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

//! Pausing the writes of all the stores of this process, e.g. while the OS can
//! suspend it.

use std::{
    fmt,
    sync::{Arc, Mutex as StdMutex, Weak},
};

use tokio::{
    runtime::Handle,
    sync::{Mutex, OwnedMutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

use crate::connection::Connection;

/// The write connection of each open store of this process.
static WRITE_CONNECTIONS: StdMutex<Vec<Weak<Mutex<Connection>>>> = StdMutex::new(Vec::new());

/// Held for writing while the writes are paused, and for reading by a store
/// that writes to its database without locking its registered write
/// connection, see [`wait_until_resumed`].
static PAUSE_LOCK: RwLock<()> = RwLock::const_new(());

/// Pause the writes of all the SQLite stores of this process.
///
/// This waits until the writes in progress are done. New ones then wait until
/// the returned [`PausedSqliteWrites`] is dropped, and so does opening a store.
/// Reads aren't affected.
///
/// Unlike when the stores are closed, nothing fails because of this, so the
/// stores can still be in use.
///
/// If the writes are paused already, this waits until they were resumed.
///
/// This must be called from within a Tokio runtime.
///
/// # iOS
///
/// iOS kills an app with the code `0xdead10cc` if it's writing to a database in
/// an app group's container while it gets suspended. To avoid that, call this
/// when the app goes to the background, end the app's background task only once
/// this has returned, and keep the writes paused until the app gets to run
/// again.
pub async fn pause_sqlite_writes() -> PausedSqliteWrites {
    let mut paused = PausedSqliteWrites {
        connections: Vec::new(),
        _pause_guard: PAUSE_LOCK.write().await,
        runtime: Handle::current(),
    };

    let connections: Vec<_> =
        WRITE_CONNECTIONS.lock().unwrap().iter().filter_map(Weak::upgrade).collect();

    for connection in connections {
        let connection = connection.lock_owned().await;

        // If the future of a write was dropped, it doesn't have the lock anymore, but
        // still runs on its blocking thread. This waits for its turn after it.
        let _ = connection.interact(|_| ()).await;

        paused.connections.push(connection);
    }

    paused
}

/// Keeps the SQLite stores of this process from writing to their databases
/// until it's dropped, see [`pause_sqlite_writes`].
#[must_use = "the writes are only paused until this is dropped"]
pub struct PausedSqliteWrites {
    connections: Vec<OwnedMutexGuard<Connection>>,
    _pause_guard: RwLockWriteGuard<'static, ()>,
    runtime: Handle,
}

impl fmt::Debug for PausedSqliteWrites {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PausedSqliteWrites").finish_non_exhaustive()
    }
}

impl Drop for PausedSqliteWrites {
    fn drop(&mut self) {
        // If a store was dropped in the meantime, this drops its connection, which has
        // to happen within a runtime, see `SqliteConnections`.
        let _guard = self.runtime.enter();
        self.connections.clear();
    }
}

/// Have [`pause_sqlite_writes`] pause whatever locks this write connection.
pub(crate) fn register_write_connection(connection: &Arc<Mutex<Connection>>) {
    let mut connections = WRITE_CONNECTIONS.lock().unwrap();
    connections.retain(|connection| connection.strong_count() > 0);
    connections.push(Arc::downgrade(connection));
}

/// Wait until the writes aren't paused, and keep them from being paused until
/// the returned guard is dropped.
///
/// This is for writing to a database without locking the registered write
/// connection of its store, e.g. because that doesn't exist yet. It must not be
/// called again while holding a guard.
pub(crate) async fn wait_until_resumed() -> RwLockReadGuard<'static, ()> {
    PAUSE_LOCK.read().await
}
