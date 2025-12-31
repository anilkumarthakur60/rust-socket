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
    #[error("Invalid signature")]
    InvalidSignature,
    #[allow(dead_code)]
    #[error("Channel not found: {0}")]
    ChannelNotFound(String),
    #[error("Unauthorized")]
    Unauthorized,
    #[allow(dead_code)]
    #[error("Payload too large")]
    PayloadTooLarge,
    #[error("Invalid event name: {0}")]
    InvalidEventName(String),
    #[error("Invalid channel name: {0}")]
    InvalidChannelName(String),
    #[error("Too many channels")]
    TooManyChannels,
    #[allow(dead_code)]
    #[error("Connection limit reached")]
    ConnectionLimitReached,
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Internal error: {0}")]
    Internal(#[from] anyhow::Error),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, msg) = match &self {
            AppError::AppNotFound(_) => (StatusCode::NOT_FOUND, self.to_string()),
            AppError::InvalidSignature => (StatusCode::FORBIDDEN, self.to_string()),
            AppError::Unauthorized => (StatusCode::UNAUTHORIZED, self.to_string()),
            AppError::ChannelNotFound(_) => (StatusCode::NOT_FOUND, self.to_string()),
            AppError::PayloadTooLarge => (StatusCode::PAYLOAD_TOO_LARGE, self.to_string()),
            AppError::InvalidEventName(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            AppError::InvalidChannelName(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            AppError::TooManyChannels => (StatusCode::BAD_REQUEST, self.to_string()),
            AppError::ConnectionLimitReached => (StatusCode::SERVICE_UNAVAILABLE, self.to_string()),
            AppError::Json(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            AppError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Internal server error".into()),
        };
        (status, Json(json!({ "error": msg }))).into_response()
    }
}

pub type ApiResult<T> = Result<T, AppError>;
