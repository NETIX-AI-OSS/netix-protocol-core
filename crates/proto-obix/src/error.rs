use thiserror::Error;

use crate::xml::El;

/// Crate-wide result alias for oBIX operations.
pub type Result<T> = std::result::Result<T, ObixError>;

/// Errors returned by the oBIX XML parser, data model, and HTTP client.
#[derive(Debug, Error)]
pub enum ObixError {
    #[error("oBIX bad URI: {0}")]
    BadUri(String),

    #[error("oBIX permission denied: {0}")]
    Permission(String),

    #[error("oBIX unsupported operation: {0}")]
    Unsupported(String),

    #[error("oBIX protocol error: {0}")]
    Protocol(String),

    #[error("HTTP {status}: {body}")]
    HttpStatus { status: u16, body: String },

    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("oBIX XML error: {0}")]
    Xml(String),

    #[error("invalid URL: {0}")]
    InvalidUrl(String),

    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("response too large: {0}")]
    ResponseTooLarge(String),

    #[error("serialization error: {0}")]
    Serialization(String),
}

/// Map an oBIX `<err>` element to a typed [`ObixError`] using its `is` contract.
pub fn err_to_error(el: &El, context: &str) -> ObixError {
    let display = el.get("display").unwrap_or("oBIX error");
    let msg = if context.is_empty() {
        display.to_string()
    } else {
        format!("{context}: {display}")
    };

    if el.is("BadUriErr") {
        ObixError::BadUri(msg)
    } else if el.is("PermissionErr") {
        ObixError::Permission(msg)
    } else if el.is("UnsupportedErr") {
        ObixError::Unsupported(msg)
    } else {
        ObixError::Protocol(msg)
    }
}
