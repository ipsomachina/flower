//! Admin-only acquisition of one group in a distributed restore point.
//! Requests follow normal group routing and leader forwarding. Each pins
//! after a linearizable leader fence, including idle groups.

use axum::Router;
use axum::extract::{Json, Query, State};
use axum::routing::post;
use flower_backup::driver::capture::{RecoveryBase, RecoveryProbe, RecoveryRange, RecoverySegment};
use flower_backup::{BackupError, Driver};
use serde::{Deserialize, Serialize};

use crate::api::{ApiError, AppState};

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/recovery/probe", post(probe))
        .route("/v1/admin/recovery/base", post(base))
        .route("/v1/admin/recovery/archive", post(archive))
}

async fn source(state: &AppState) -> Result<&Driver, ApiError> {
    state.node.ensure_leader().await.map_err(ApiError::node)?;
    state
        .backup
        .as_deref()
        .filter(|driver| driver.captures_replica(state.node.group(), state.node.engine()))
        .ok_or_else(|| ApiError::Unavailable("backup not configured for this replica".into()))
}

fn failure(error: BackupError) -> ApiError {
    ApiError::Failure {
        code: "recovery_capture".into(),
        message: error.to_string(),
    }
}

#[derive(Default, Deserialize)]
struct ProbeRequest {
    #[serde(default)]
    attest_members: bool,
}

/// These fields belong to the live transport, never to a stored probe or its digest.
#[derive(Serialize)]
struct CaptureResponse<T> {
    #[serde(flatten)]
    capture: T,
    recovery_protocol: u8,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    members_attested: bool,
}

async fn probe(
    State(state): State<AppState>,
    Query(request): Query<ProbeRequest>,
) -> Result<Json<CaptureResponse<RecoveryProbe>>, ApiError> {
    let source = source(&state).await?;
    let members_attested = request.attest_members;
    let membership = if members_attested {
        state
            .node
            .attest_recovery_v2(true)
            .await
            .map_err(|e| ApiError::Unavailable(e.to_string()))?
    } else {
        None
    };
    let probe = source
        .recovery_probe(state.node.group())
        .await
        .map_err(failure)?;
    if members_attested && state.node.membership().log_id != membership {
        return Err(ApiError::Unavailable(format!(
            "{}: membership changed during the probe; retry",
            state.node.group()
        )));
    }
    Ok(Json(CaptureResponse {
        capture: probe,
        recovery_protocol: 2,
        members_attested,
    }))
}

async fn base(
    State(state): State<AppState>,
) -> Result<Json<CaptureResponse<RecoveryBase>>, ApiError> {
    let source = source(&state).await?;
    let membership = state
        .node
        .attest_recovery_v2(true)
        .await
        .map_err(|e| ApiError::Unavailable(e.to_string()))?;
    let base = source
        .capture_recovery_base(state.node.group())
        .await
        .map_err(failure)?;
    if state.node.membership().log_id != membership {
        return Err(ApiError::Unavailable(format!(
            "{}: membership changed during base capture; retry",
            state.node.group()
        )));
    }
    Ok(Json(CaptureResponse {
        capture: base,
        recovery_protocol: 2,
        members_attested: true,
    }))
}

async fn archive(
    State(state): State<AppState>,
    Json(range): Json<RecoveryRange>,
) -> Result<Json<Vec<RecoverySegment>>, ApiError> {
    let source = source(&state).await?;
    // Fence a known membership transition before writing any new object.
    let membership = state.node.membership().log_id;
    let checked = membership.is_some_and(|id| id.index > range.after);
    if checked {
        state
            .node
            .attest_recovery_v2(true)
            .await
            .map_err(|e| ApiError::Unavailable(e.to_string()))?;
    }
    let segments = source
        .capture_recovery_range(state.node.group(), &range)
        .await
        .map_err(failure)?;
    if state.node.membership().log_id != membership
        || (!checked && segments.iter().any(|s| !s.membership.is_empty()))
    {
        state
            .node
            .attest_recovery_v2(true)
            .await
            .map_err(|e| ApiError::Unavailable(e.to_string()))?;
    }
    Ok(Json(segments))
}
