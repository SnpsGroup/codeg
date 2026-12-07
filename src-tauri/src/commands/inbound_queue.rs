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
    let mut settings = match app_metadata_service::get_value(conn, KEY_INBOUND_QUEUE_SETTINGS).await
    {
        Ok(Some(raw)) => serde_json::from_str(&raw).unwrap_or_default(),
        _ => InboundQueueSettings::default(),
    };
    settings.has_password = matches!(keyring_store::get_secret(PASSWORD_SECRET), Ok(Some(_)));
    settings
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

/// The password the caller supplied, else the stored one — but the stored one
/// only when `stored_allowed` (see [`same_broker`]).
fn resolve_password(
    supplied: Option<String>,
    stored_allowed: bool,
) -> Result<String, AppCommandError> {
    if let Some(password) = supplied.filter(|p| !p.is_empty()) {
        return Ok(password);
    }
    if !stored_allowed {
        return Err(AppCommandError::invalid_input(
            "enter the broker password: the stored one is only used with the saved URL and username",
        ));
    }
    keyring_store::get_secret(PASSWORD_SECRET)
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
    let _saving = SETTINGS_LOCK.lock().await;
    let persisted = load_inbound_queue_settings(conn).await;
    let change = secret_change(&persisted, &desired, password);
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
    if let Err(err) = app_metadata_service::upsert_value(conn, KEY_INBOUND_QUEUE_SETTINGS, &raw).await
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
    Ok(load_inbound_queue_settings(conn).await)
}

pub async fn test_inbound_queue_connection_core(
    conn: &DatabaseConnection,
    settings: InboundQueueSettings,
    password: Option<String>,
) -> Result<(), AppCommandError> {
    let uri = {
        let _reading = SETTINGS_LOCK.lock().await;
        let persisted = load_inbound_queue_settings(conn).await;
        let password = resolve_password(password, same_broker(&persisted, &settings))?;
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
    let _reading = SETTINGS_LOCK.lock().await;
    // Checked under the manager's connection lock: see `subscribe`.
    let prepare = async {
        let settings = load_inbound_queue_settings(conn).await;
        if !settings.enabled {
            return Err(AppCommandError::configuration_missing(
                "the message queue is not enabled in settings",
            ));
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
        let password = resolve_password(None, true)?;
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
        .subscribe(conversation_id, discoverable, emitter, prepare)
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
        assert_eq!(resolve_password(Some("pw".into()), false).unwrap(), "pw");
        let err = resolve_password(None, false).unwrap_err();
        assert!(err.to_string().contains("enter the broker password"), "{err}");
    }

    /// Testing against another URL or user never borrows the stored password.
    #[tokio::test]
    async fn testing_another_broker_requires_the_password() {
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
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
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

    /// A deleted conversation gets no inbox.
    #[tokio::test]
    async fn a_deleted_conversation_cannot_subscribe() {
        let db = crate::db::test_helpers::fresh_in_memory_db().await;
        persist(&db.conn, &broker("amqp://localhost:5672", "codeg")).await;
        let folder = crate::db::test_helpers::seed_folder(&db, "/tmp/codeg-inbound-deleted").await;
        let id = crate::db::test_helpers::seed_conversation(
            &db,
            folder,
            crate::models::agent::AgentType::Codex,
        )
        .await;
        conversation_service::soft_delete(&db.conn, id).await.unwrap();
        let err = inbound_queue_subscribe_core(&db.conn, &EventEmitter::Noop, id, false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("conversation not found"), "{err}");
        assert!(!manager().is_subscribed(id));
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
