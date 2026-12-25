//! Reload the API keys when the files in the key directories change.

use std::sync::Arc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::Duration;

use notify::{EventKindMask, RecommendedWatcher, RecursiveMode, Watcher};

use super::ApiKeyStore;
use super::key_dirs::{KeyDirs, LoadedKeys, PRIMARY_KEY_NAME};
use super::key_set::JwtRbac;

/// Read the directories this often, in case a change is not noticed, e.g. on NFS.
const POLL_INTERVAL: Duration = Duration::from_secs(30);

/// Wait this long after a change, to read a burst of changes at once.
const DEBOUNCE: Duration = Duration::from_millis(200);

/// Whether this node must have a key to send to its peers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrimaryKey {
    /// Cluster mode, peers require a key.
    Required,
    /// Single node mode, or no read-write key directory.
    Optional,
}

/// Keeps the keys of an [`ApiKeyStore`] in line with the key directories.
pub struct KeyWatcher {
    pub dirs: KeyDirs,
    pub jwt_rbac: JwtRbac,
    pub primary_key: PrimaryKey,
    pub store: ApiKeyStore,

    /// The keys the store has now.
    pub loaded: LoadedKeys,

    /// The last primary key seen. Still sent to peers if `primary` is removed.
    pub peer_key: Option<String>,
}

impl KeyWatcher {
    /// Watch the key directories on a background thread, for as long as Qdrant runs.
    pub fn spawn(self) -> std::io::Result<()> {
        thread::Builder::new()
            .name("api-key-watcher".to_string())
            .spawn(move || self.run())?;
        Ok(())
    }

    fn run(mut self) {
        // `sender` lives as long as the loop, so the receiver never disconnects
        let (sender, receiver) = mpsc::channel();
        let _watcher = self.watch(sender.clone());

        // Catch changes made between reading the keys at startup and watching the directories
        self.reload();

        loop {
            match receiver.recv_timeout(POLL_INTERVAL) {
                Ok(()) => {
                    thread::sleep(DEBOUNCE);
                    while receiver.try_recv().is_ok() {}
                }
                Err(RecvTimeoutError::Timeout) => {}
                // Can't happen while `sender` lives, don't spin if it does
                Err(RecvTimeoutError::Disconnected) => thread::sleep(POLL_INTERVAL),
            }

            self.reload();
        }
    }

    /// Notify `sender` on every change in the key directories.
    ///
    /// Returns `None` if the directories can't be watched, they're only polled then.
    fn watch(&self, sender: mpsc::Sender<()>) -> Option<RecommendedWatcher> {
        let handler = move |event: notify::Result<notify::Event>| {
            // Reading the keys must not trigger a reload
            if event.is_ok_and(|event| event.kind.is_access()) {
                return;
            }
            let _ = sender.send(());
        };
        let config = notify::Config::default().with_event_kinds(EventKindMask::CORE);

        let mut watcher = match RecommendedWatcher::new(handler, config) {
            Ok(watcher) => watcher,
            Err(err) => {
                log::warn!(
                    "Can't watch the API key directories, reading them every {}s instead: {err}",
                    POLL_INTERVAL.as_secs(),
                );
                return None;
            }
        };

        for dir in self.dirs.paths() {
            if let Err(err) = watcher.watch(dir, RecursiveMode::NonRecursive) {
                log::warn!(
                    "Can't watch API key directory {}, reading it every {}s instead: {err}",
                    dir.display(),
                    POLL_INTERVAL.as_secs(),
                );
            }
        }

        Some(watcher)
    }

    /// Read the key directories, and swap in their keys if they changed.
    ///
    /// Keeps the current keys if the directories can't be read. A read during a change may see
    /// part of it, then the events that follow the change trigger another read.
    pub fn reload(&mut self) {
        let loaded = match self.dirs.read() {
            Ok(loaded) => loaded,
            Err(err) => {
                log::error!("Failed to reload API keys, keeping the current keys: {err}");
                self.store.record_reload(Some(err.to_string()));
                return;
            }
        };

        if loaded != self.loaded {
            let keys = match loaded.key_set(&self.jwt_rbac) {
                Ok(keys) => keys,
                Err(err) => {
                    log::error!("Failed to reload API keys, keeping the current keys: {err}");
                    self.store.record_reload(Some(err));
                    return;
                }
            };

            if let Some(primary) = loaded.primary() {
                self.peer_key = Some(primary.value.clone());
            }

            // Accept the new keys before handing any of them to peers
            self.store.keys.store(Arc::new(keys));
            let callback = loaded.callback().map(|key| key.value.as_str());
            if let Err(err) = self
                .store
                .internal_api_key
                .set(self.peer_key.as_deref(), callback)
            {
                // Keys are printable ASCII, so this does not happen
                log::error!("Failed to use reloaded API key for peers: {err}");
            }

            loaded.log(&self.dirs, &self.jwt_rbac);
            self.loaded = loaded;
        }

        self.store.record_reload(None);

        match self.primary_key {
            PrimaryKey::Required if self.loaded.primary().is_none() => {
                log::error!(
                    "No `{PRIMARY_KEY_NAME}` API key, still sending the previous primary key \
                     to peers. Add a `{PRIMARY_KEY_NAME}` key that all peers accept.",
                );
            }
            PrimaryKey::Required | PrimaryKey::Optional => {}
        }
    }
}
