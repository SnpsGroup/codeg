//! Settings and command surface of the per-conversation AMQP inbox
//! (`crate::inbound_queue`).
//!
//! The broker address and user live in `app_metadata`; the password lives in
//! the secret store (OS keyring on desktop, `tokens.json` on a server) and is
//! never returned to a client — `has_password` is all the UI learns.

use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};

use crate::app_error::AppCommandError;
use crate::db::service::{app_metadata_service, conversation_service, folder_service};
use crate::inbound_queue::{
    build_broker_uri, manager, DiscoveryInfo, InboundQueueChange, InboundSubscription,
    INBOUND_QUEUE_CHANGED_EVENT,
};
use crate::keyring_store;
use crate::web::event_bridge::{emit_event, EventEmitter};

pub const KEY_INBOUND_QUEUE_SETTINGS: &str = "inbound_queue.settings";
const PASSWORD_SECRET: &str = "inbound-queue-password";

/// The settings and the password live in two stores and are written in two
/// steps. Every save holds this lock from the first write until the old
/// subscriptions are ended, and every reader that uses them together holds it
/// while reading — a subscribe until its queue exists — so none sees the
/// settings of before a save with the password of after, and no subscription
/// made with the old settings outlives a save.
// ponytail: one process-wide lock; saves and subscribes are rare and short.
static SETTINGS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Advanced by every save, before it lets go of [`SETTINGS_LOCK`]. A reader
/// that read the secret store without the lock (it may block on a keychain
/// prompt) knows its password still goes with the settings when the
/// generation it saw before reading is the one it finds under the lock.
static SETTINGS_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Advances [`SETTINGS_GENERATION`] when dropped: on every way out of a save.
struct NextGeneration;

impl Drop for NextGeneration {
    fn drop(&mut self) {
        SETTINGS_GENERATION.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct InboundQueueSettings {
    pub enabled: bool,
    /// `amqps://host[:port][/vhost]`, without credentials.
    pub url: String,
    pub username: String,
    /// Output only; ignored on save.
    pub has_password: bool,
}

pub async fn load_inbound_queue_settings(conn: &DatabaseConnection) -> InboundQueueSettings {
    let mut settings = load_saved_settings(conn).await;
    settings.has_password = matches!(read_stored_password().await, Ok(Some(_)));
    settings
}

/// The persisted settings, without asking the secret store (`has_password`
/// false).
async fn load_saved_settings(conn: &DatabaseConnection) -> InboundQueueSettings {
    match app_metadata_service::get_value(conn, KEY_INBOUND_QUEUE_SETTINGS).await {
        Ok(Some(raw)) => serde_json::from_str(&raw).unwrap_or_default(),
        _ => InboundQueueSettings::default(),
    }
}

/// Read the stored password off the async threads: the OS keyring may block
/// on a prompt.
async fn read_stored_password() -> Result<Option<String>, String> {
    tokio::task::spawn_blocking(|| keyring_store::get_secret(PASSWORD_SECRET))
        .await
        .unwrap_or_else(|e| Err(format!("secret store read failed: {e}")))
}

/// Read the stored password (when `read`) with no lock held, so a keychain
/// prompt stalls this caller alone, then take [`SETTINGS_LOCK`]. A save in
/// between means reading again: what is returned goes with the settings the
/// caller reads under the lock.
async fn read_then_lock(
    read: bool,
) -> (
    Option<Result<Option<String>, String>>,
    tokio::sync::MutexGuard<'static, ()>,
) {
    loop {
        let generation = SETTINGS_GENERATION.load(std::sync::atomic::Ordering::SeqCst);
        let stored = if read {
            Some(read_stored_password().await)
        } else {
            None
        };
        let reading = SETTINGS_LOCK.lock().await;
        if SETTINGS_GENERATION.load(std::sync::atomic::Ordering::SeqCst) == generation {
            return (stored, reading);
        }
    }
}

/// Push the persisted switch onto the runtime flag. Called at startup.
pub async fn apply_persisted_inbound_queue_config(conn: &DatabaseConnection) {
    crate::inbound_queue::set_enabled(load_inbound_queue_settings(conn).await.enabled);
}

/// Whether `requested` names the broker and user the stored password was saved
/// for. The stored password is never sent anywhere else.
fn same_broker(persisted: &InboundQueueSettings, requested: &InboundQueueSettings) -> bool {
    persisted.url.trim() == requested.url.trim()
        && persisted.username.trim() == requested.username.trim()
}

/// The password the caller supplied, else the stored one as read from the
/// secret store — `stored` is `None` where the stored one is not allowed (see
/// [`same_broker`]).
fn resolve_password(
    supplied: Option<String>,
    stored: Option<Result<Option<String>, String>>,
) -> Result<String, AppCommandError> {
    if let Some(password) = supplied.filter(|p| !p.is_empty()) {
        return Ok(password);
    }
    let Some(stored) = stored else {
        return Err(AppCommandError::invalid_input(
            "enter the broker password: the stored one is only used with the saved URL and username",
        ));
    };
    stored
        .map_err(AppCommandError::configuration_invalid)?
        .ok_or_else(|| AppCommandError::configuration_missing("broker password is not set"))
}

#[derive(Debug, PartialEq, Eq)]
enum SecretChange {
    Store(String),
    Delete,
    Keep,
}

/// What a save does to the stored password. A supplied one replaces it. The
/// stored one belongs to the broker and user it was saved with and must not
/// follow a new URL or username, so it is deleted then — whether or not one
/// seems to be stored: a secret store that fails to read would otherwise look
/// empty and keep it, and deleting a missing one is a no-op.
fn secret_change(
    persisted: &InboundQueueSettings,
    desired: &InboundQueueSettings,
    password: Option<String>,
) -> SecretChange {
    match password.filter(|p| !p.is_empty()) {
        Some(password) => SecretChange::Store(password),
        None if !same_broker(persisted, desired) => SecretChange::Delete,
        None => SecretChange::Keep,
    }
}

/// Persist, then end every live subscription: they belong to the broker (or
/// the user) that was configured before.
pub async fn set_inbound_queue_settings_core(
    conn: &DatabaseConnection,
    emitter: &EventEmitter,
    mut desired: InboundQueueSettings,
    password: Option<String>,
) -> Result<InboundQueueSettings, AppCommandError> {
    desired.url = desired.url.trim().to_string();
    desired.username = desired.username.trim().to_string();
    if desired.enabled {
        // Shape only; the password plays no part in what is being checked.
        build_broker_uri(&desired.url, &desired.username, "")
            .map_err(AppCommandError::invalid_input)?;
    }
    {
        let _saving = SETTINGS_LOCK.lock().await;
        // Dropped before `_saving`.
        let _next = NextGeneration;
        // URL and username are all `secret_change` looks at.
        let persisted = load_saved_settings(conn).await;
        let change = secret_change(&persisted, &desired, password);
        // The save's own write stays under the lock: it is what the lock
        // keeps consistent.
        match &change {
            SecretChange::Store(password) => keyring_store::set_secret(PASSWORD_SECRET, password)
                .map_err(AppCommandError::configuration_invalid)?,
            SecretChange::Delete => keyring_store::delete_secret(PASSWORD_SECRET)
                .map_err(AppCommandError::configuration_invalid)?,
            SecretChange::Keep => {}
        }
        desired.has_password = false;
        let raw = serde_json::to_string(&desired)
            .map_err(|e| AppCommandError::invalid_input(e.to_string()))?;
        if let Err(err) =
            app_metadata_service::upsert_value(conn, KEY_INBOUND_QUEUE_SETTINGS, &raw).await
        {
            // The new password must not stay behind with the old URL and user.
            if matches!(change, SecretChange::Store(_)) {
                if let Err(cleanup) = keyring_store::delete_secret(PASSWORD_SECRET) {
                    tracing::warn!(%cleanup, "inbound queue: could not withdraw the new password");
                }
            }
            return Err(AppCommandError::from(err));
        }
        crate::inbound_queue::set_enabled(desired.enabled);
        manager().shutdown().await;
        emit_event(
            emitter,
            INBOUND_QUEUE_CHANGED_EVENT,
            InboundQueueChange {
                conversation_id: None,
            },
        );
    }
    Ok(load_inbound_queue_settings(conn).await)
}

pub async fn test_inbound_queue_connection_core(
    conn: &DatabaseConnection,
    settings: InboundQueueSettings,
    password: Option<String>,
) -> Result<(), AppCommandError> {
    let password = password.filter(|p| !p.is_empty());
    // The stored password is not even read for another broker or user.
    let read = password.is_none() && same_broker(&load_saved_settings(conn).await, &settings);
    let uri = {
        let (stored, _reading) = read_then_lock(read).await;
        let persisted = load_saved_settings(conn).await;
        let stored = stored.filter(|_| same_broker(&persisted, &settings));
        let password = resolve_password(password, stored)?;
        build_broker_uri(&settings.url, settings.username.trim(), &password)
            .map_err(AppCommandError::invalid_input)?
    };
    crate::inbound_queue::test_connection(&uri).await
}

pub async fn inbound_queue_subscribe_core(
    conn: &DatabaseConnection,
    emitter: &EventEmitter,
    conversation_id: i32,
    discoverable: bool,
) -> Result<InboundSubscription, AppCommandError> {
    // Before anything this request may wait on: a close of the conversation
    // from here on refuses the subscribe (see `subscribe`).
    let mark = manager().close_mark();
    let not_enabled =
        || AppCommandError::configuration_missing("the message queue is not enabled in settings");
    // No reason to touch the secret store when switched off.
    if !load_saved_settings(conn).await.enabled {
        return Err(not_enabled());
    }
    let (stored, _reading) = read_then_lock(true).await;
    // Checked under the manager's connection lock: see `subscribe`.
    let prepare = async {
        let settings = load_saved_settings(conn).await;
        if !settings.enabled {
            return Err(not_enabled());
        }
        // Only a live conversation can have an inbox.
        let conversation = conversation_service::get_by_id(conn, conversation_id)
            .await
            .map_err(|_| AppCommandError::not_found("conversation not found"))?;
        let folder = folder_service::get_folder_by_id(conn, conversation.folder_id)
            .await
            .ok()
            .flatten()
            .map(|f| f.name);
        let agent_type = serde_json::to_value(conversation.agent_type)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_default();
        // Read for these very settings: no save came in between.
        let password = resolve_password(None, stored)?;
        let uri = build_broker_uri(&settings.url, &settings.username, &password)
            .map_err(AppCommandError::configuration_invalid)?;
        Ok((
            uri,
            DiscoveryInfo {
                title: conversation.title,
                folder,
                agent_type,
            },
        ))
    };
    manager()
        .subscribe(conversation_id, discoverable, mark, emitter, prepare)
        .await
}

// -------- Tauri commands -----------------------------------------------------
// The web handlers in `web::handlers::inbound_queue` mirror these one to one.

#[cfg(feature = "tauri-runtime")]
#[tauri::command]
pub async fn get_inbound_queue_settings(
    db: tauri::State<'_, crate::db::AppDatabase>,
) -> Result<InboundQueueSettings, AppCommandError> {
    Ok(load_inbound_queue_settings(&db.conn).await)
}

#[cfg(feature = "tauri-runtime")]
#[tauri::command]
pub async fn set_inbound_queue_settings(
    app: tauri::AppHandle,
    db: tauri::State<'_, crate::db::AppDatabase>,
    settings: InboundQueueSettings,
    password: Option<String>,
) -> Result<InboundQueueSettings, AppCommandError> {
    set_inbound_queue_settings_core(&db.conn, &EventEmitter::from_app(&app), settings, password)
        .await
}

#[cfg(feature = "tauri-runtime")]
#[tauri::command]
pub async fn test_inbound_queue_connection(
    db: tauri::State<'_, crate::db::AppDatabase>,
    settings: InboundQueueSettings,
    password: Option<String>,
) -> Result<(), AppCommandError> {
    test_inbound_queue_connection_core(&db.conn, settings, password).await
}

#[cfg(feature = "tauri-runtime")]
#[tauri::command]
pub async fn inbound_queue_subscribe(
    app: tauri::AppHandle,
    db: tauri::State<'_, crate::db::AppDatabase>,
    conversation_id: i32,
    discoverable: bool,
) -> Result<InboundSubscription, AppCommandError> {
    inbound_queue_subscribe_core(
        &db.conn,
        &EventEmitter::from_app(&app),
        conversation_id,
        discoverable,
    )
    .await
}

#[cfg(feature = "tauri-runtime")]
#[tauri::command]
pub async fn inbound_queue_unsubscribe(conversation_id: i32) -> Result<(), AppCommandError> {
    manager().unsubscribe(conversation_id).await;
    Ok(())
}

#[cfg(feature = "tauri-runtime")]
#[tauri::command]
pub async fn inbound_queue_list() -> Result<Vec<InboundSubscription>, AppCommandError> {
    Ok(manager().list())
}

#[cfg(feature = "tauri-runtime")]
#[tauri::command]
pub async fn inbound_queue_resolve(
    conversation_id: i32,
    message_id: String,
    accept: bool,
) -> Result<Option<String>, AppCommandError> {
    manager()
        .resolve(conversation_id, &message_id, accept)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Held for the whole body of every test here that takes or waits on the
    /// process-wide [`SETTINGS_LOCK`] (or stalls the process-wide manager),
    /// so their timing assertions see only their own traffic.
    static TEST_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn settings_default_to_off_and_survive_garbage() {
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        assert!(!load_inbound_queue_settings(&db.conn).await.enabled);
        app_metadata_service::upsert_value(&db.conn, KEY_INBOUND_QUEUE_SETTINGS, "not json")
            .await
            .unwrap();
        assert!(!load_inbound_queue_settings(&db.conn).await.enabled);
    }

    #[tokio::test]
    async fn enabling_requires_a_safe_broker_url() {
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        let plaintext_remote = InboundQueueSettings {
            enabled: true,
            url: "amqp://mq.example.com".into(),
            username: "codeg".into(),
            has_password: false,
        };
        assert!(set_inbound_queue_settings_core(
            &db.conn,
            &EventEmitter::Noop,
            plaintext_remote,
            None
        )
        .await
        .is_err());
        assert!(!load_inbound_queue_settings(&db.conn).await.enabled);
    }

    fn broker(url: &str, username: &str) -> InboundQueueSettings {
        InboundQueueSettings {
            enabled: true,
            url: url.into(),
            username: username.into(),
            has_password: false,
        }
    }

    #[test]
    fn the_stored_password_is_bound_to_the_saved_broker_and_user() {
        let saved = broker("amqps://mq.example.com:5671/prod", "codeg");
        assert!(same_broker(
            &saved,
            &broker(" amqps://mq.example.com:5671/prod ", " codeg ")
        ));
        for other in [
            broker("amqps://attacker.example:5671", "codeg"),
            broker("amqps://mq.example.com:5671/other", "codeg"),
            broker("amqps://mq.example.com:5671/prod", "admin"),
        ] {
            assert!(!same_broker(&saved, &other), "{other:?}");
        }
        // A supplied password is always usable; the stored one is refused
        // before the secret store is even read.
        assert_eq!(resolve_password(Some("pw".into()), None).unwrap(), "pw");
        let err = resolve_password(None, None).unwrap_err();
        assert!(err.to_string().contains("enter the broker password"), "{err}");
    }

    /// Testing against another URL or user never borrows the stored password.
    #[tokio::test]
    async fn testing_another_broker_requires_the_password() {
        let _serial = TEST_SERIAL.lock().await;
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        let saved = broker("amqps://mq.example.com:5671/prod", "codeg");
        app_metadata_service::upsert_value(
            &db.conn,
            KEY_INBOUND_QUEUE_SETTINGS,
            &serde_json::to_string(&saved).unwrap(),
        )
        .await
        .unwrap();
        for (other, password) in [
            (broker("amqps://attacker.example:5671", "codeg"), None),
            (broker("amqps://attacker.example:5671", "codeg"), Some(String::new())),
            (broker("amqps://mq.example.com:5671/prod", "x"), None),
        ] {
            let err = test_inbound_queue_connection_core(&db.conn, other, password)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("enter the broker password"), "{err}");
        }
    }

    /// Saving another URL or user without a password deletes the stored one,
    /// even when the secret store could not say whether one exists
    /// (`has_password` false).
    #[test]
    fn a_new_broker_or_user_deletes_the_stored_password() {
        let saved = broker("amqps://mq.example.com:5671/prod", "codeg");
        assert!(!saved.has_password);
        for other in [
            broker("amqps://attacker.example:5671", "codeg"),
            broker("amqps://mq.example.com:5671/prod", "admin"),
        ] {
            assert_eq!(secret_change(&saved, &other, None), SecretChange::Delete);
            assert_eq!(
                secret_change(&saved, &other, Some(String::new())),
                SecretChange::Delete
            );
            assert_eq!(
                secret_change(&saved, &other, Some("pw".into())),
                SecretChange::Store("pw".into())
            );
        }
        let same = broker(" amqps://mq.example.com:5671/prod ", "codeg");
        assert_eq!(secret_change(&saved, &same, None), SecretChange::Keep);
        assert_eq!(
            secret_change(&saved, &same, Some("new".into())),
            SecretChange::Store("new".into())
        );
    }

    async fn persist(conn: &DatabaseConnection, settings: &InboundQueueSettings) {
        app_metadata_service::upsert_value(
            conn,
            KEY_INBOUND_QUEUE_SETTINGS,
            &serde_json::to_string(settings).unwrap(),
        )
        .await
        .unwrap();
    }

    /// A save cannot land between a subscribe's reading of the settings and
    /// the subscription it makes with them: it waits for the subscribe, which
    /// therefore works with the settings of before the save throughout, and
    /// whose subscription the save then ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_save_waits_for_a_subscribe_in_flight() {
        let _serial = TEST_SERIAL.lock().await;
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        let before = broker("amqp://localhost:5672", "codeg");
        persist(&db.conn, &before).await;
        // The broker is stalled: the subscribe holds the settings while it
        // waits for the connection.
        let stalled = manager().stall_for_test().await;
        let subscribe = tokio::spawn({
            let conn = db.conn.clone();
            async move { inbound_queue_subscribe_core(&conn, &EventEmitter::Noop, -7, false).await }
        });
        // The subscribe holds the settings once it has read the secret store.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while SETTINGS_LOCK.try_lock().is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the subscribe never took the settings lock");
        // Same URL and user, so the stored password is not touched.
        let save = tokio::spawn({
            let conn = db.conn.clone();
            let after = InboundQueueSettings {
                enabled: false,
                ..before.clone()
            };
            async move { set_inbound_queue_settings_core(&conn, &EventEmitter::Noop, after, None).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!save.is_finished(), "the save went ahead of the subscribe");
        assert!(load_inbound_queue_settings(&db.conn).await.enabled);
        drop(stalled);

        let err = subscribe.await.unwrap().unwrap_err();
        // It read the settings of before the save (still enabled) and got as
        // far as the conversation.
        assert!(err.to_string().contains("conversation not found"), "{err}");
        save.await.unwrap().unwrap();
        assert!(!load_inbound_queue_settings(&db.conn).await.enabled);
    }

    /// A conversation numbered above `floor`. The manager is process-wide,
    /// every test database numbers its conversations from 1, and tests
    /// elsewhere close low ids on it: a close of "this" id by another test
    /// would refuse this test's subscribe.
    async fn seed_conversation_above(db: &crate::db::AppDatabase, floor: i32) -> i32 {
        let folder = crate::db::test_helpers::seed_folder(db, "/tmp/codeg-inbound").await;
        loop {
            let id = crate::db::test_helpers::seed_conversation(
                db,
                folder,
                crate::models::agent::AgentType::Codex,
            )
            .await;
            if id > floor {
                return id;
            }
        }
    }

    /// A deleted conversation gets no inbox.
    #[tokio::test]
    async fn a_deleted_conversation_cannot_subscribe() {
        let _serial = TEST_SERIAL.lock().await;
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        persist(&db.conn, &broker("amqp://localhost:5672", "codeg")).await;
        let id = seed_conversation_above(&db, 100).await;
        conversation_service::soft_delete(&db.conn, id).await.unwrap();
        let err = inbound_queue_subscribe_core(&db.conn, &EventEmitter::Noop, id, false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("conversation not found"), "{err}");
        assert!(!manager().is_subscribed(id));
    }

    /// A close that lands while a subscribe waits for the settings finds
    /// nothing to unsubscribe yet; the subscribe is refused. A conversation
    /// that was already completed or cancelled (statuses also set on live
    /// conversations) is not refused for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_conversation_closed_while_its_subscribe_waits_stays_unsubscribed() {
        let _serial = TEST_SERIAL.lock().await;
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        persist(&db.conn, &broker("amqp://localhost:5672", "codeg")).await;
        for (status, floor) in [("completed", 110), ("cancelled", 120)] {
            let id = seed_conversation_above(&db, floor).await;
            let saving = SETTINGS_LOCK.lock().await;
            let subscribe = tokio::spawn({
                let conn = db.conn.clone();
                async move { inbound_queue_subscribe_core(&conn, &EventEmitter::Noop, id, false).await }
            });
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(!subscribe.is_finished());
            crate::commands::conversations::update_conversation_status_core(
                &db.conn,
                id,
                status.into(),
            )
            .await
            .unwrap();
            drop(saving);
            let err = subscribe.await.unwrap().unwrap_err();
            assert!(err.to_string().contains("closed"), "{status}: {err}");
            assert!(!manager().is_subscribed(id));

            // Whatever the machine has (a stored password, a local broker),
            // this one is not refused for the close.
            match inbound_queue_subscribe_core(&db.conn, &EventEmitter::Noop, id, false).await {
                Err(err) => assert!(!err.to_string().contains("closed"), "{status}: {err}"),
                Ok(_) => manager().unsubscribe(id).await,
            }
        }
    }

    #[tokio::test]
    async fn subscribing_is_refused_while_disabled() {
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        let err = inbound_queue_subscribe_core(&db.conn, &EventEmitter::Noop, 1, false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not enabled"), "{err}");
    }
}
