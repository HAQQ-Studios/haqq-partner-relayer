use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    time::Duration,
};

use axum::{
    error_handling::HandleErrorLayer, http::StatusCode, routing::get, BoxError, Extension, Json,
    Router,
};
use jito_relayer::{health_manager::HealthState, relayer::RelayerHandle};
use log::debug;
use serde::Serialize;
use tower::{buffer::BufferLayer, limit::RateLimitLayer, ServiceBuilder};

pub struct RelayerState {
    slot_health: Arc<RwLock<HealthState>>,
    is_connected_to_block_engine: Arc<AtomicBool>,
    mempool_enabled: bool,
    relayer_handle: RelayerHandle,
}

impl RelayerState {
    pub fn new(
        slot_health: Arc<RwLock<HealthState>>,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        mempool_enabled: bool,
        relayer_handle: RelayerHandle,
    ) -> RelayerState {
        RelayerState {
            slot_health,
            is_connected_to_block_engine: is_connected_to_block_engine.clone(),
            mempool_enabled,
            relayer_handle,
        }
    }
}

#[derive(Serialize, Debug)]
pub struct RelayerStatus {
    slots_healthy: bool,
    is_connected_to_block_engine: bool,
    validators_connected: Vec<String>,
}

pub fn build_relayer_router(
    state: Arc<RelayerState>,
    max_buffered_request: usize,
    requests_per_second: u64,
) -> Router {
    async fn homepage() -> &'static str {
        "haqq partner relayer"
    }

    async fn get_health(
        Extension(state): Extension<Arc<RelayerState>>,
    ) -> (StatusCode, &'static str) {
        let slots_healthy = *state.slot_health.read().unwrap() == HealthState::Healthy;
        let router_ok =
            !state.mempool_enabled || state.is_connected_to_block_engine.load(Ordering::Relaxed);

        let (status, health) = if slots_healthy && router_ok {
            (StatusCode::OK, "ok")
        } else {
            (StatusCode::SERVICE_UNAVAILABLE, "unhealthy")
        };

        debug!("get_health: {}", health);
        (status, health)
    }

    async fn get_status(Extension(state): Extension<Arc<RelayerState>>) -> Json<RelayerStatus> {
        let status = RelayerStatus {
            slots_healthy: *state.slot_health.read().unwrap() == HealthState::Healthy,
            is_connected_to_block_engine: state
                .is_connected_to_block_engine
                .load(Ordering::Relaxed),
            validators_connected: state
                .relayer_handle
                .connected_validators()
                .iter()
                .map(|p| p.to_string())
                .collect(),
        };
        debug!("get_status: {:?}", status);

        Json(status)
    }

    Router::new()
        .route("/", get(homepage))
        .route("/health", get(get_health))
        .route("/status", get(get_status))
        .layer(
            ServiceBuilder::new()
                .layer(HandleErrorLayer::new(|err: BoxError| async move {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Unhandled error: {}", err),
                    )
                }))
                .layer(BufferLayer::new(max_buffered_request))
                .layer(RateLimitLayer::new(
                    requests_per_second,
                    Duration::from_secs(1),
                )),
        )
        .layer(Extension(state))
}

pub async fn start_relayer_web_server(
    state: Arc<RelayerState>,
    addr: SocketAddr,
    max_buffered_request: usize,
    requests_per_second: u64,
    exit: Arc<AtomicBool>,
) {
    let app = build_relayer_router(state, max_buffered_request, requests_per_second);
    match axum::Server::try_bind(&addr) {
        Ok(builder) => {
            let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
            let server_task = tokio::spawn(async move {
                if let Err(err) = builder
                    .serve(app.into_make_service())
                    .with_graceful_shutdown(async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                {
                    log::warn!("relayer web server exited with error: {err}");
                }
            });
            while !exit.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let _ = shutdown_tx.send(());
            let abort_handle = server_task.abort_handle();
            if tokio::time::timeout(Duration::from_millis(500), server_task)
                .await
                .is_err()
            {
                abort_handle.abort();
            }
        }
        Err(err) => {
            log::warn!("failed to bind relayer web server on {addr}: {err}");
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn test_health_endpoint_status_codes() {
        let slot_health = Arc::new(RwLock::new(HealthState::Unhealthy));
        let is_connected = Arc::new(AtomicBool::new(false));
        let state = Arc::new(RelayerState::new(
            slot_health.clone(),
            &is_connected,
            true,
            RelayerHandle::new(&Arc::new(RwLock::new(std::collections::HashMap::new()))),
        ));
        let app = build_relayer_router(state, 16, 100);

        let check = |router: Router| async move {
            router
                .oneshot(
                    Request::builder()
                        .uri("/health")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
        };

        assert_eq!(check(app.clone()).await, StatusCode::SERVICE_UNAVAILABLE);

        *slot_health.write().unwrap() = HealthState::Healthy;
        assert_eq!(check(app.clone()).await, StatusCode::SERVICE_UNAVAILABLE);

        is_connected.store(true, Ordering::Relaxed);
        assert_eq!(check(app).await, StatusCode::OK);

        // When outbound router forwarding is disabled, healthy slots alone return 200 OK.
        let offline_state = Arc::new(RelayerState::new(
            slot_health,
            &Arc::new(AtomicBool::new(false)),
            false,
            RelayerHandle::new(&Arc::new(RwLock::new(std::collections::HashMap::new()))),
        ));
        assert_eq!(
            check(build_relayer_router(offline_state, 16, 100)).await,
            StatusCode::OK
        );
    }
}
