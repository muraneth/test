#[derive(Debug)]
pub enum Error {
    ConnectionFailed(String),
    AuthenticationFailed(String),
    SubscriptionFailed(String),
    MessageParsingFailed(String),
    ConnectionClosed(String),
    OrderFailed(String),
    InvalidConnectionIndex,
    UnsupportedExchange(String),
    NetworkError(String),
    DeserializationError(String),
    SerializationError(String),
    InvalidParameters(String),
    Timeout(String),
    RateLimitExceeded,
    InsufficientFunds,
    PermissionDenied,
    ApiError(String),
    ParseError(String),
    DatabaseError(String),
    BizError(String),
    ChannelClosed(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::ConnectionFailed(msg) => write!(f, "Connection failed: {}", msg),
            Error::AuthenticationFailed(msg) => write!(f, "Authentication failed: {}", msg),
            Error::SubscriptionFailed(msg) => write!(f, "Subscription failed: {}", msg),
            Error::MessageParsingFailed(msg) => write!(f, "Message parsing failed: {}", msg),
            Error::ConnectionClosed(msg) => write!(f, "Connection closed: {}", msg),
            Error::OrderFailed(msg) => write!(f, "Order failed: {}", msg),
            Error::InvalidConnectionIndex => write!(f, "Invalid connection index"),
            Error::UnsupportedExchange(exchange) => write!(f, "Unsupported exchange: {}", exchange),
            Error::NetworkError(msg) => write!(f, "Network error: {}", msg),
            Error::DeserializationError(msg) => write!(f, "Deserialization error: {}", msg),
            Error::SerializationError(msg) => write!(f, "Serialization error: {}", msg),
            Error::InvalidParameters(msg) => write!(f, "Invalid parameters: {}", msg),
            Error::RateLimitExceeded => write!(f, "Rate limit exceeded"),
            Error::InsufficientFunds => write!(f, "Insufficient funds"),
            Error::PermissionDenied => write!(f, "Permission denied"),
            Error::Timeout(msg) => write!(f, "Timeout: {}", msg),
            Error::ApiError(msg) => write!(f, "API error: {}", msg),
            Error::ParseError(msg)=>write!(f, "parse data error: {}", msg),
            Error::DatabaseError(msg) => write!(f, "Database error: {}", msg),
            Error::BizError(msg) => write!(f, "Biz error: {}", msg),
            Error::ChannelClosed(msg) => write!(f, "Channel closed: {}", msg),
        }
    }
}

impl std::error::Error for Error {}



impl From<reqwest::Error> for Error {
    fn from(err: reqwest::Error) -> Self {
        Error::NetworkError(err.to_string())
    }
}
