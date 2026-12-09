//! HTTP handlers for the per-conversation AMQP inbox — the web-mode mirror of
//! the Tauri commands in `commands::inbound_queue`.

use std::sync::Arc;

use axum::{extract::Extension, Json};
use serde::Deserialize;

use crate::app_error::AppCommandError;
use crate::app_state::AppState;
use crate::commands::inbound_queue::{
    deliver_approved_core, inbound_queue_resolve_core, inbound_queue_subscribe_core,
    load_inbound_queue_settings, set_inbound_queue_settings_core,
    test_inbound_queue_connection_core, InboundQueueSettings,
};
use crate::inbound_queue::{manager, InboundSubscription};

pub async fn get_inbound_queue_settings(
    Extension(state): Extension<Arc<AppState>>,
) -> Result<Json<InboundQueueSettings>, AppCommandError> {
    Ok(Json(load_inbound_queue_settings(&state.db.conn).await))
}

#[derive(Deserialize)]
pub struct SettingsParams {
    pub settings: InboundQueueSettings,
    #[serde(default)]
    pub password: Option<String>,
}

pub async fn set_inbound_queue_settings(
    Extension(state): Extension<Arc<AppState>>,
    Json(params): Json<SettingsParams>,
) -> Result<Json<InboundQueueSettings>, AppCommandError> {
    let saved = set_inbound_queue_settings_core(
        &state.db.conn,
        &state.emitter,
        params.settings,
        params.password,
    )
    .await?;
    Ok(Json(saved))
}

pub async fn test_inbound_queue_connection(
    Extension(state): Extension<Arc<AppState>>,
    Json(params): Json<SettingsParams>,
) -> Result<Json<()>, AppCommandError> {
    test_inbound_queue_connection_core(&state.db.conn, params.settings, params.password).await?;
    Ok(Json(()))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscribeParams {
    pub conversation_id: i32,
    #[serde(default)]
    pub discoverable: bool,
}

pub async fn inbound_queue_subscribe(
    Extension(state): Extension<Arc<AppState>>,
    Json(params): Json<SubscribeParams>,
) -> Result<Json<InboundSubscription>, AppCommandError> {
    let subscription = inbound_queue_subscribe_core(
        &state.db.conn,
        &state.emitter,
        params.conversation_id,
        params.discoverable,
    )
    .await?;
    Ok(Json(subscription))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationParams {
    pub conversation_id: i32,
}

pub async fn inbound_queue_unsubscribe(
    Json(params): Json<ConversationParams>,
) -> Result<Json<()>, AppCommandError> {
    manager().unsubscribe(params.conversation_id).await;
    Ok(Json(()))
}

pub async fn inbound_queue_list() -> Result<Json<Vec<InboundSubscription>>, AppCommandError> {
    Ok(Json(manager().list()))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveParams {
    pub conversation_id: i32,
    pub message_id: String,
    pub accept: bool,
}

pub async fn inbound_queue_resolve(
    Extension(state): Extension<Arc<AppState>>,
    Json(params): Json<ResolveParams>,
) -> Result<Json<()>, AppCommandError> {
    inbound_queue_resolve_core(
        &state.connection_manager,
        &state.db,
        params.conversation_id,
        &params.message_id,
        params.accept,
    )
    .await?;
    Ok(Json(()))
}

pub async fn inbound_queue_deliver(
    Extension(state): Extension<Arc<AppState>>,
    Json(params): Json<ConversationParams>,
) -> Result<Json<()>, AppCommandError> {
    deliver_approved_core(
        &state.connection_manager,
        &state.db,
        params.conversation_id,
    )
    .await;
    Ok(Json(()))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageParams {
    pub conversation_id: i32,
    pub message_id: String,
}

pub async fn inbound_queue_discard(
    Json(params): Json<MessageParams>,
) -> Result<Json<()>, AppCommandError> {
    manager()
        .discard(params.conversation_id, &params.message_id)
        .await?;
    Ok(Json(()))
}
