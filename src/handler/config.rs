use crate::types::exchange::ExchangeType;

/// Configuration for orderbook streaming
#[derive(Debug, Clone)]
pub struct StreamConfig {
    /// Which exchanges to connect to
    pub exchanges: Vec<ExchangeType>,
    
    /// Symbols to subscribe to (e.g., "BTCUSDT", "ETHUSDT")
    pub symbols: Vec<String>,
    
    /// Number of WebSocket connections per exchange (for load balancing)
    pub connections_per_exchange: usize,
    
    /// Buffer size for the channel
    pub channel_buffer_size: usize,
    
    /// Enable automatic reconnection on disconnect
    pub auto_reconnect: bool,
    
    /// Maximum reconnection attempts (None for infinite)
    pub max_reconnect_attempts: Option<usize>,
    
    /// Whether to send raw updates or processed snapshots
    pub send_raw_updates: bool,
    
    /// Whether to maintain local orderbook state
    pub maintain_local_orderbook: bool,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            exchanges: vec![],
            symbols: vec![],
            connections_per_exchange: 1,
            channel_buffer_size: 10000,
            auto_reconnect: true,
            max_reconnect_attempts: Some(10),
            send_raw_updates: false,
            maintain_local_orderbook: true,
        }
    }
}

impl StreamConfig {
    pub fn new() -> Self {
        Self::default()
    }
    
    pub fn with_exchanges(mut self, exchanges: Vec<ExchangeType>) -> Self {
        self.exchanges = exchanges;
        self
    }
    
    pub fn with_symbols(mut self, symbols: Vec<String>) -> Self {
        self.symbols = symbols;
        self
    }
    
    pub fn with_connections_per_exchange(mut self, count: usize) -> Self {
        self.connections_per_exchange = count;
        self
    }
    
    pub fn with_channel_buffer_size(mut self, size: usize) -> Self {
        self.channel_buffer_size = size;
        self
    }
    
    pub fn with_auto_reconnect(mut self, enabled: bool) -> Self {
        self.auto_reconnect = enabled;
        self
    }
    
    pub fn with_raw_updates(mut self, enabled: bool) -> Self {
        self.send_raw_updates = enabled;
        self
    }
    
    pub fn validate(&self) -> Result<(), String> {
        if self.exchanges.is_empty() {
            return Err("At least one exchange must be specified".to_string());
        }
        
        if self.symbols.is_empty() {
            return Err("At least one symbol must be specified".to_string());
        }
        
        if self.connections_per_exchange == 0 {
            return Err("connections_per_exchange must be greater than 0".to_string());
        }
        
        if self.channel_buffer_size == 0 {
            return Err("channel_buffer_size must be greater than 0".to_string());
        }
        
        Ok(())
    }
}

