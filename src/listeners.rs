//! Desktop plugin listeners shared by JavaScript channels and Rust callbacks.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use tauri::{AppHandle, Manager, Runtime};

const CLICK_EVENT: &str = "notificationClicked";
type ClickCallback = dyn Fn(serde_json::Value) + Send + Sync;
type ClickDemand = dyn Fn(bool) -> crate::Result<()> + Send + Sync;

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
enum ListenerId {
    Channel(u32),
    Native(u64),
}

struct NativeListener {
    active: AtomicBool,
    callback: Box<ClickCallback>,
}

#[derive(Clone)]
enum Subscriber {
    Channel(tauri::ipc::Channel<serde_json::Value>),
    Native(Arc<NativeListener>),
}

#[derive(Default)]
struct ListenerState {
    events: HashMap<String, HashMap<ListenerId, Subscriber>>,
    // Preserve the shipped JS activation command, without letting it withdraw
    // demand from other JS channels or Rust listeners.
    legacy_click_active: bool,
    revision: u64,
}

impl ListenerState {
    fn click_active(&self) -> bool {
        self.legacy_click_active || self.events.get(CLICK_EVENT).is_some_and(|s| !s.is_empty())
    }
}

#[derive(Default)]
struct ListenerRegistry {
    state: RwLock<ListenerState>,
    next_native_id: AtomicU64,
}

static LISTENERS: OnceLock<Arc<ListenerRegistry>> = OnceLock::new();

fn registry() -> &'static Arc<ListenerRegistry> {
    LISTENERS.get_or_init(|| Arc::new(ListenerRegistry::default()))
}

fn lock_error(error: impl std::fmt::Display) -> crate::Error {
    crate::Error::Io(std::io::Error::other(format!(
        "Notification listeners lock poisoned: {error}"
    )))
}

/// Keeps a Rust notification click callback registered until dropped.
///
/// Callbacks run on the platform delivery thread, outside the listener lock.
/// A delivery already in progress may finish after the guard is dropped.
#[must_use = "dropping the listener unregisters its callback"]
pub struct NotificationClickListener {
    registry: Arc<ListenerRegistry>,
    id: ListenerId,
    listener: Arc<NativeListener>,
    platform: Arc<ClickDemand>,
}

impl Drop for NotificationClickListener {
    fn drop(&mut self) {
        self.listener.active.store(false, Ordering::Release);
        if let Err(error) = self.registry.remove(CLICK_EVENT, self.id, &*self.platform) {
            log::warn!("Failed to unregister notification click listener: {error}");
        }
    }
}

impl ListenerRegistry {
    fn insert(&self, event: &str, id: ListenerId, subscriber: Subscriber) -> crate::Result<()> {
        let replaced = {
            let mut state = self.state.write().map_err(lock_error)?;
            let replaced = state
                .events
                .entry(event.to_owned())
                .or_default()
                .insert(id, subscriber);
            state.revision += 1;
            replaced
        };
        // Channel destruction may call back into its webview.
        drop(replaced);
        Ok(())
    }

    fn remove(&self, event: &str, id: ListenerId, platform: &ClickDemand) -> crate::Result<()> {
        let removed = {
            let mut state = self.state.write().map_err(lock_error)?;
            let removed = if let Some(subscribers) = state.events.get_mut(event) {
                let removed = subscribers.remove(&id);
                if subscribers.is_empty() {
                    state.events.remove(event);
                }
                removed
            } else {
                None
            };
            state.revision += 1;
            removed
        };
        drop(removed);
        if event == CLICK_EVENT {
            self.sync_click_demand(platform)?;
        }
        Ok(())
    }

    fn sync_click_demand(&self, platform: &ClickDemand) -> crate::Result<()> {
        loop {
            let (active, revision) = {
                let state = self.state.read().map_err(lock_error)?;
                (state.click_active(), state.revision)
            };
            // Activation may synchronously drain a buffered click. Callbacks can
            // register/drop listeners; never hold the registry lock across it.
            platform(active)?;
            if self.state.read().map_err(lock_error)?.revision == revision {
                return Ok(());
            }
            // Reapply current demand after reentry or a concurrent registration,
            // so an older deactivation cannot leave a newer listener disabled.
        }
    }

    fn set_legacy_click_active(&self, active: bool, platform: &ClickDemand) -> crate::Result<()> {
        {
            let mut state = self.state.write().map_err(lock_error)?;
            state.legacy_click_active = active;
            state.revision += 1;
        }
        self.sync_click_demand(platform)
    }

    fn register_native(
        self: &Arc<Self>,
        callback: impl Fn(serde_json::Value) + Send + Sync + 'static,
        platform: Arc<ClickDemand>,
    ) -> crate::Result<NotificationClickListener> {
        let id = ListenerId::Native(self.next_native_id.fetch_add(1, Ordering::Relaxed));
        let listener = Arc::new(NativeListener {
            active: AtomicBool::new(true),
            callback: Box::new(callback),
        });
        self.insert(CLICK_EVENT, id, Subscriber::Native(listener.clone()))?;
        let guard = NotificationClickListener {
            registry: self.clone(),
            id,
            listener,
            platform,
        };
        // Install the callback before activation drains pending clicks. On an
        // activation error the guard removes only this new registration.
        self.sync_click_demand(&*guard.platform)?;
        Ok(guard)
    }

    fn trigger(&self, event: &str, payload: &str) -> crate::Result<()> {
        let subscribers: Vec<Subscriber> = self
            .state
            .read()
            .map_err(lock_error)?
            .events
            .get(event)
            .map(|subscribers| subscribers.values().cloned().collect())
            .unwrap_or_default();
        if subscribers.is_empty() {
            return Ok(());
        }
        let value: serde_json::Value = serde_json::from_str(payload)
            .map_err(crate::error::PluginInvokeError::CannotDeserializeResponse)?;
        for subscriber in subscribers {
            match subscriber {
                Subscriber::Channel(channel) => {
                    let _ = channel.send(value.clone());
                }
                Subscriber::Native(listener) if listener.active.load(Ordering::Acquire) => {
                    (listener.callback)(value.clone());
                }
                Subscriber::Native(_) => {}
            }
        }
        Ok(())
    }
}

pub fn init() {
    let _ = registry();
}

#[cfg(all(target_os = "windows", not(feature = "notify-rust")))]
pub fn has_listeners(event: &str) -> bool {
    registry().state.read().is_ok_and(|state| {
        state
            .events
            .get(event)
            .is_some_and(|subscribers| !subscribers.is_empty())
    })
}

// Owned payload is supplied by the platform FFI bridges.
#[allow(clippy::needless_pass_by_value)]
pub fn trigger(event: &str, payload: String) -> crate::Result<()> {
    registry().trigger(event, &payload)
}

fn platform_demand<R: Runtime>(app: AppHandle<R>) -> Arc<ClickDemand> {
    Arc::new(move |active| {
        let notifications = app.try_state::<crate::Notifications<R>>().ok_or_else(|| {
            crate::Error::Io(std::io::Error::other(
                "Notifications plugin is not initialized",
            ))
        })?;
        notifications.apply_click_listener_active(active)?;
        #[cfg(all(target_os = "windows", not(feature = "notify-rust")))]
        if active {
            notifications.drain_pending_clicks();
        }
        Ok(())
    })
}

pub(crate) fn register_native<R: Runtime>(
    app: AppHandle<R>,
    callback: impl Fn(serde_json::Value) + Send + Sync + 'static,
) -> crate::Result<NotificationClickListener> {
    registry().register_native(callback, platform_demand(app))
}

pub(crate) fn set_click_listener_active<R: Runtime>(
    app: AppHandle<R>,
    active: bool,
) -> crate::Result<()> {
    registry().set_legacy_click_active(active, &*platform_demand(app))
}

// Tauri commands receive serde-deserialized owned values.
#[allow(clippy::needless_pass_by_value)]
#[tauri::command]
pub fn register_listener<R: Runtime>(
    app: AppHandle<R>,
    event: String,
    handler: tauri::ipc::Channel<serde_json::Value>,
) -> crate::Result<()> {
    let id = ListenerId::Channel(handler.id());
    registry().insert(&event, id, Subscriber::Channel(handler))?;
    if event == CLICK_EVENT {
        let platform = platform_demand(app);
        if let Err(error) = registry().sync_click_demand(&*platform) {
            let _ = registry().remove(&event, id, &*platform);
            return Err(error);
        }
    }
    Ok(())
}

#[allow(clippy::needless_pass_by_value)]
#[tauri::command]
pub fn remove_listener<R: Runtime>(
    app: AppHandle<R>,
    event: String,
    channel_id: u32,
) -> crate::Result<()> {
    registry().remove(
        &event,
        ListenerId::Channel(channel_id),
        &*platform_demand(app),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::sync::{Mutex, mpsc};
    use std::time::Duration;

    fn recorded_platform() -> (Arc<AtomicBool>, Arc<ClickDemand>) {
        let active = Arc::new(AtomicBool::new(false));
        let recorded = active.clone();
        (
            active,
            Arc::new(move |value| {
                recorded.store(value, Ordering::SeqCst);
                Ok(())
            }),
        )
    }

    #[test]
    fn native_and_js_listeners_keep_independent_identity_and_demand() {
        let registry = Arc::new(ListenerRegistry::default());
        let (active, platform) = recorded_platform();
        let js_events = Arc::new(Mutex::new(Vec::<Value>::new()));
        let received = js_events.clone();
        let channel = tauri::ipc::Channel::new(move |body| {
            let tauri::ipc::InvokeResponseBody::Json(body) = body else {
                panic!("notification payload must be JSON");
            };
            received
                .lock()
                .unwrap()
                .push(serde_json::from_str(&body).unwrap());
            Ok(())
        });
        let channel_id = channel.id();
        registry
            .insert(
                CLICK_EVENT,
                ListenerId::Channel(channel_id),
                Subscriber::Channel(channel),
            )
            .unwrap();
        // Force equal numeric IDs across the two public subscriber kinds.
        registry
            .next_native_id
            .store(u64::from(channel_id), Ordering::Relaxed);
        let native_events = Arc::new(Mutex::new(Vec::new()));
        let received = native_events.clone();
        let native = registry
            .register_native(
                move |event| {
                    received.lock().unwrap().push(event);
                },
                platform.clone(),
            )
            .unwrap();
        registry.set_legacy_click_active(false, &*platform).unwrap();
        assert!(active.load(Ordering::SeqCst));
        registry
            .trigger(CLICK_EVENT, r#"{"id":7,"data":{"route":"chat"}}"#)
            .unwrap();
        assert_eq!(*native_events.lock().unwrap(), *js_events.lock().unwrap());
        assert_eq!(
            *native_events.lock().unwrap(),
            vec![json!({"id":7,"data":{"route":"chat"}})]
        );

        // Dropping a Send guard on another thread must leave JS demand intact.
        std::thread::spawn(move || drop(native)).join().unwrap();
        assert!(active.load(Ordering::SeqCst));
        registry.trigger(CLICK_EVENT, r#"{"id":8}"#).unwrap();
        assert_eq!(native_events.lock().unwrap().len(), 1);
        assert_eq!(js_events.lock().unwrap().len(), 2);
        registry
            .remove(CLICK_EVENT, ListenerId::Channel(channel_id), &*platform)
            .unwrap();
        assert!(!active.load(Ordering::SeqCst));
    }

    #[test]
    fn callback_can_drop_itself_and_register_a_successor() {
        let registry = Arc::new(ListenerRegistry::default());
        let (active, platform) = recorded_platform();
        let current = Arc::new(Mutex::new(None::<NotificationClickListener>));
        let successor = Arc::new(Mutex::new(None::<NotificationClickListener>));
        let events = Arc::new(Mutex::new(Vec::new()));
        let owner = current.clone();
        let next_owner = successor.clone();
        let registry_in_callback = registry.clone();
        let platform_in_callback = platform.clone();
        let received = events.clone();
        *current.lock().unwrap() = Some(
            registry
                .register_native(
                    move |_| {
                        owner.lock().unwrap().take();
                        let received = received.clone();
                        *next_owner.lock().unwrap() = Some(
                            registry_in_callback
                                .register_native(
                                    move |event| {
                                        received.lock().unwrap().push(event);
                                    },
                                    platform_in_callback.clone(),
                                )
                                .unwrap(),
                        );
                    },
                    platform,
                )
                .unwrap(),
        );

        registry.trigger(CLICK_EVENT, r#"{"id":1}"#).unwrap();
        assert!(current.lock().unwrap().is_none());
        assert!(active.load(Ordering::SeqCst));
        registry.trigger(CLICK_EVENT, r#"{"id":2}"#).unwrap();
        assert_eq!(*events.lock().unwrap(), vec![json!({"id":2})]);
        successor.lock().unwrap().take();
        assert!(!active.load(Ordering::SeqCst));
    }

    #[test]
    fn registration_precedes_buffer_drain_without_replaying_to_later_subscribers() {
        let registry = Arc::new(ListenerRegistry::default());
        let pending = Arc::new(Mutex::new(Some(json!({"id":17}))));
        let delivery_registry = Arc::downgrade(&registry);
        let platform: Arc<ClickDemand> = Arc::new(move |active| {
            if active {
                let pending = pending.lock().unwrap().take();
                if let Some(payload) = pending {
                    delivery_registry
                        .upgrade()
                        .unwrap()
                        .trigger(CLICK_EVENT, &payload.to_string())?;
                }
            }
            Ok(())
        });
        let events = Arc::new(Mutex::new(Vec::new()));
        let received = events.clone();
        let first = registry
            .register_native(
                move |event| {
                    received.lock().unwrap().push(event);
                },
                platform.clone(),
            )
            .unwrap();
        let later = Arc::new(Mutex::new(Vec::new()));
        let received = later.clone();
        let second = registry
            .register_native(
                move |event| {
                    received.lock().unwrap().push(event);
                },
                platform.clone(),
            )
            .unwrap();
        assert_eq!(*events.lock().unwrap(), vec![json!({"id":17})]);
        assert!(later.lock().unwrap().is_empty());
        drop(first);
        registry.set_legacy_click_active(false, &*platform).unwrap();
        registry.trigger(CLICK_EVENT, r#"{"id":18}"#).unwrap();
        assert_eq!(*later.lock().unwrap(), vec![json!({"id":18})]);
        drop(second);
    }

    #[test]
    fn failed_activation_rolls_back_only_the_new_listener() {
        let registry = Arc::new(ListenerRegistry::default());
        let (active, platform) = recorded_platform();
        let events = Arc::new(Mutex::new(Vec::new()));
        let received = events.clone();
        let existing = registry
            .register_native(
                move |event| {
                    received.lock().unwrap().push(event);
                },
                platform.clone(),
            )
            .unwrap();
        let fail_once = AtomicBool::new(true);
        let healthy_platform = platform.clone();
        let failing_platform: Arc<ClickDemand> = Arc::new(move |value| {
            if fail_once.swap(false, Ordering::SeqCst) {
                return Err(crate::Error::Io(std::io::Error::other("activation failed")));
            }
            healthy_platform(value)
        });
        let result = registry.register_native(
            |_| panic!("failed listener must be retired"),
            failing_platform,
        );
        assert!(result.is_err());
        assert!(active.load(Ordering::SeqCst));
        registry.trigger(CLICK_EVENT, r#"{"id":23}"#).unwrap();
        assert_eq!(*events.lock().unwrap(), vec![json!({"id":23})]);
        drop(existing);
        assert!(!active.load(Ordering::SeqCst));
    }

    #[test]
    fn stale_deactivation_reconciles_a_concurrent_registration() {
        let registry = Arc::new(ListenerRegistry::default());
        let active = Arc::new(AtomicBool::new(false));
        let recorded = active.clone();
        let (deactivating, started) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let released = Mutex::new(released);
        let block_once = AtomicBool::new(true);
        let platform: Arc<ClickDemand> = Arc::new(move |value| {
            if !value && block_once.swap(false, Ordering::SeqCst) {
                deactivating.send(()).unwrap();
                released
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            recorded.store(value, Ordering::SeqCst);
            Ok(())
        });
        let first = registry.register_native(|_| {}, platform.clone()).unwrap();
        let retire = std::thread::spawn(move || drop(first));
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = registry.register_native(|_| {}, platform).unwrap();
        release.send(()).unwrap();
        retire.join().unwrap();
        assert!(active.load(Ordering::SeqCst));
        drop(second);
        assert!(!active.load(Ordering::SeqCst));
    }
}
