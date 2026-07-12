use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("App not found: {0}")]
    AppNotFound(String),
    #[error("App is disabled: {0}")]
    AppDisabled(String),
    #[error("Invalid signature")]
    InvalidSignature,

    #[error("Unauthorized")]
    Unauthorized,
    #[error("Invalid event name: {0}")]
    InvalidEventName(String),
    #[error("Invalid channel name: {0}")]
    InvalidChannelName(String),
    #[error("Too many channels")]
    TooManyChannels,
    #[error("Event data exceeds {0} KB")]
    PayloadTooLarge(usize),
    #[error("Batch exceeds {0} events")]
    BatchTooLarge(usize),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Internal error: {0}")]
    Internal(#[from] anyhow::Error),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = match &self {
            AppError::AppNotFound(_) => StatusCode::NOT_FOUND,
            AppError::AppDisabled(_) => StatusCode::FORBIDDEN,
            AppError::InvalidSignature => StatusCode::FORBIDDEN,
            AppError::Unauthorized => StatusCode::UNAUTHORIZED,
            AppError::InvalidEventName(_) => StatusCode::BAD_REQUEST,
            AppError::InvalidChannelName(_) => StatusCode::BAD_REQUEST,
            AppError::TooManyChannels => StatusCode::BAD_REQUEST,
            AppError::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            AppError::BatchTooLarge(_) => StatusCode::BAD_REQUEST,
            AppError::Json(_) => StatusCode::BAD_REQUEST,
            AppError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let msg = match &self {
            AppError::Internal(_) => "Internal server error".into(),
            other => other.to_string(),
        };
        (status, Json(json!({ "error": msg }))).into_response()
    }
}

pub type ApiResult<T> = Result<T, AppError>;
