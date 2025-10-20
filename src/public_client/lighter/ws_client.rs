use crate::{log_debug, log_error, log_info, log_warn};
use async_trait::async_trait;
use chrono::Utc;
use futures::SinkExt;
use futures::StreamExt;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream};

use crate::error::Error;
use crate::public_client::traits::PublicDataClient;
use crate::handler::ChannelAdapter;
use crate::types::*;
use futures::stream::{SplitSink, SplitStream};
use std::sync::Arc;
use tokio::sync::Mutex;
use std::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::RwLock;

type WsStream = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

pub const LIGHTER_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";

#[derive(Debug, serde::Serialize)]
struct LighterSubscriptionRequest {
    #[serde(rename = "type")]
    msg_type: String,
    channel: String,
}

#[derive(Debug, Clone)]
struct ConnectionState {
    is_connected: Arc<AtomicBool>,
    is_reconnecting: Arc<AtomicBool>,
    last_message_received: Arc<RwLock<Option<u64>>>,
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            is_connected: Arc::new(AtomicBool::new(false)),
            is_reconnecting: Arc::new(AtomicBool::new(false)),
            last_message_received: Arc::new(RwLock::new(None)),
        }
    }

    fn set_connected(&self, connected: bool) {
        self.is_connected.store(connected, Ordering::SeqCst);
    }

    fn is_connected(&self) -> bool {
        self.is_connected.load(Ordering::SeqCst)
    }

    fn set_reconnecting(&self, reconnecting: bool) {
        self.is_reconnecting.store(reconnecting, Ordering::SeqCst);
    }

    fn is_reconnecting(&self) -> bool {
        self.is_reconnecting.load(Ordering::SeqCst)
    }

    async fn update_last_message(&self) {
        let now = Utc::now().timestamp_millis() as u64;
        let mut msg_guard = self.last_message_received.write().await;
        *msg_guard = Some(now);
    }

    async fn get_last_message(&self) -> Option<u64> {
        let msg_guard = self.last_message_received.read().await;
        *msg_guard
    }
}

#[derive(Clone)]
pub struct LighterPublicClient {
    connection_id: usize,
    websocket_reader: Arc<Mutex<Option<SplitStream<WsStream>>>>,
    websocket_writer: Arc<Mutex<Option<SplitSink<WsStream, Message>>>>,
    subscribed_markets: Arc<Mutex<HashSet<String>>>,
    market_id_map: Arc<Mutex<HashMap<String, u32>>>, // symbol -> market_index
    adapter: Option<ChannelAdapter>,
    
    connection_state: ConnectionState,
    
    health_check_interval: Duration,
    max_message_wait_time: Duration,
    max_reconnect_attempts: u32,
    reconnect_backoff_base: Duration,
}

#[async_trait]
impl PublicDataClient for LighterPublicClient {
    fn connection_id(&self) -> usize {
        self.connection_id
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        self.connect().await?;
        self.start_message_processor();
        self.start_health_monitor();
        Ok(())
    }

    async fn subscribe(&mut self, symbols: &[String]) -> Result<(), Error> {
        let mut websocket_writer_guard = self.websocket_writer.lock().await;
        let writer = websocket_writer_guard.as_mut()
            .ok_or_else(|| Error::ConnectionFailed("No active connection".to_string()))?;

        // For Lighter, we need market indices. Default to sequential 0, 1, 2...
        // In production, you'd fetch actual market indices from REST API
        let market_id_map = self.market_id_map.lock().await;
        
        for (idx, symbol) in symbols.iter().enumerate() {
            let market_index = *market_id_map.get(symbol)
                .unwrap_or(&(idx as u32));
            
            let subscription = LighterSubscriptionRequest {
                msg_type: "subscribe".to_string(),
                channel: format!("order_book/{}", market_index),
            };

            writer
                .send(Message::Text(serde_json::to_string(&subscription).unwrap()))
                .await
                .map_err(|e| Error::SubscriptionFailed(e.to_string()))?;
        }

        // Track subscribed markets
        {
            let mut subscribed_markets_guard = self.subscribed_markets.lock().await;
            for symbol in symbols {
                subscribed_markets_guard.insert(symbol.clone());
            }
        }

        log_info!("Subscribed to {} Lighter orderbook markets", symbols.len());
        Ok(())
    }
    
    fn set_adapter(&mut self, adapter: ChannelAdapter) {
        self.adapter = Some(adapter);
    }
}

impl LighterPublicClient {
    pub fn new(connection_id: usize) -> Self {
        Self {
            connection_id,
            websocket_reader: Arc::new(Mutex::new(None)),
            websocket_writer: Arc::new(Mutex::new(None)),
            subscribed_markets: Arc::new(Mutex::new(HashSet::new())),
            market_id_map: Arc::new(Mutex::new(HashMap::new())),
            adapter: None,
            connection_state: ConnectionState::new(),
            health_check_interval: Duration::from_secs(30),
            max_message_wait_time: Duration::from_secs(60),
            max_reconnect_attempts: 5,
            reconnect_backoff_base: Duration::from_secs(1),
        }
    }
    
    /// Set market ID mapping (symbol -> market_index)
    pub async fn set_market_id_map(&mut self, map: HashMap<String, u32>) {
        let mut market_id_map = self.market_id_map.lock().await;
        *market_id_map = map;
    }

    async fn connect(&mut self) -> Result<(), Error> {
        log_info!("Connecting to Lighter WebSocket, conn_id: {}", self.connection_id);
        
        let (ws_stream, _) = connect_async(LIGHTER_WS_URL)
            .await
            .map_err(|e| Error::ConnectionFailed(e.to_string()))?;

        let (write, read) = ws_stream.split();

        {
            let mut writer_guard = self.websocket_writer.lock().await;
            *writer_guard = Some(write);
        }
        {
            let mut reader_guard = self.websocket_reader.lock().await;
            *reader_guard = Some(read);
        }

        self.connection_state.set_connected(true);
        self.connection_state.set_reconnecting(false);
       
        log_info!("✅ Lighter WebSocket connected, conn_id: {}", self.connection_id);
        Ok(())
    }

    fn start_message_processor(&self) {
        let reader = Arc::clone(&self.websocket_reader);
        let writer = Arc::clone(&self.websocket_writer);
        let adapter = self.adapter.clone();
        let connection_state = self.connection_state.clone();
        let conn_id = self.connection_id;
        
        tokio::spawn(async move {
            log_info!("Starting Lighter WebSocket message processor, conn_id: {}", conn_id);
            
            loop {
                let message = {
                    let mut reader_guard = reader.lock().await;
                    if let Some(reader_stream) = reader_guard.as_mut() {
                        reader_stream.next().await
                    } else {
                        log_debug!("No WebSocket reader available, conn_id: {}", conn_id);
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                };

                match message {
                    Some(Ok(Message::Text(text))) => {
                        Self::handle_text_message(&text, &adapter, &connection_state, conn_id).await;
                    }
                    Some(Ok(Message::Ping(data))) => {
                        Self::handle_ping(&writer, data).await;
                    }
                    Some(Ok(Message::Close(_))) => {
                        log_info!("Received close message, conn_id: {}", conn_id);
                        connection_state.set_connected(false);
                        break;
                    }
                    Some(Err(e)) => {
                        log_error!("WebSocket error: {}, conn_id: {}", e, conn_id);
                        connection_state.set_connected(false);
                        break;
                    }
                    None => {
                        log_warn!("WebSocket stream ended, conn_id: {}", conn_id);
                        connection_state.set_connected(false);
                        break;
                    }
                    _ => {
                        log_debug!("Received other message type, conn_id: {}", conn_id);
                    }
                }
            }

            log_info!("Message processor ended for conn_id: {}", conn_id);
        });
    }

    fn start_health_monitor(&self) {
        let connection_state = self.connection_state.clone();
        let health_check_interval = self.health_check_interval;
        let max_message_wait_time = self.max_message_wait_time;
        let conn_id = self.connection_id;
        let self_clone = self.clone();
        
        tokio::spawn(async move {
            let mut health_timer = tokio::time::interval(health_check_interval);
            
            loop {
                health_timer.tick().await;

                if !connection_state.is_connected() {
                    log_warn!("🔴 Lighter connection unhealthy, conn_id: {}", conn_id);
                    
                    if !connection_state.is_reconnecting() {
                        connection_state.set_reconnecting(true);
                        
                        match self_clone.perform_reconnection().await {
                            Ok(_) => {
                                log_info!("Health monitor successfully reconnected, conn_id: {}", conn_id);
                                self_clone.restore_subscriptions().await;
                                continue;
                            }
                            Err(e) => {
                                log_error!("Health monitor failed to reconnect: {}, conn_id: {}", e, conn_id);
                            }
                        }
                    }
                    continue;
                }

                // Check if we've received messages recently
                let last_msg = connection_state.get_last_message().await;
                let now = Utc::now().timestamp_millis() as u64;
                
                if let Some(last_msg_time) = last_msg {
                    let time_since_last_msg = now - last_msg_time;
                    let max_wait_ms = max_message_wait_time.as_millis() as u64;
                    
                    if time_since_last_msg > max_wait_ms {
                        log_error!("No message received for {}ms, marking as disconnected, conn_id: {}", 
                                 time_since_last_msg, conn_id);
                        connection_state.set_connected(false);
                    }
                }
            }
        });
    }

    async fn restore_subscriptions(&self) -> Result<(), Error> {
        let conn_id = self.connection_id;
        let markets = self.subscribed_markets.lock().await.iter().cloned().collect::<Vec<String>>();
        
        if markets.is_empty() {
            log_info!("No markets to restore, conn_id: {}", conn_id);
            return Ok(());
        }

        tokio::time::sleep(Duration::from_millis(1000)).await;
        log_info!("Restoring subscriptions, conn_id: {}", conn_id);
    
        let mut websocket_writer_guard = self.websocket_writer.lock().await;
        let writer = websocket_writer_guard.as_mut()
            .ok_or_else(|| Error::ConnectionFailed("No active connection".to_string()))?;

        let market_id_map = self.market_id_map.lock().await;
        
        for (idx, market) in markets.iter().enumerate() {
            let market_index = *market_id_map.get(market)
                .unwrap_or(&(idx as u32));
            
            let subscription = LighterSubscriptionRequest {
                msg_type: "subscribe".to_string(),
                channel: format!("order_book/{}", market_index),
            };

            writer
                .send(Message::Text(serde_json::to_string(&subscription).unwrap()))
                .await
                .map_err(|e| Error::SubscriptionFailed(e.to_string()))?;
        }

        Ok(())
    }

    async fn perform_reconnection(&self) -> Result<(), Error> {
        log_info!("Starting reconnection process, conn_id: {}", self.connection_id);

        // Close existing connections
        {
            let mut writer_guard = self.websocket_writer.lock().await;
            if let Some(writer) = writer_guard.as_mut() {
                let _ = writer.close().await;
            }
            *writer_guard = None;
        }
        {
            let mut reader_guard = self.websocket_reader.lock().await;
            *reader_guard = None;
        }

        // Attempt reconnection with exponential backoff
        for attempt in 1..=self.max_reconnect_attempts {
            let delay = self.reconnect_backoff_base * 2_u32.pow(attempt - 1);
            let delay = std::cmp::min(delay, Duration::from_secs(30));

            log_info!("Reconnection attempt {}/{} after {:?}, conn_id: {}", 
                    attempt, self.max_reconnect_attempts, delay, self.connection_id);
            
            tokio::time::sleep(delay).await;

            match connect_async(LIGHTER_WS_URL).await {
                Ok((ws_stream, _)) => {
                    let (write, read) = ws_stream.split();
                    
                    {
                        let mut writer_guard = self.websocket_writer.lock().await;
                        *writer_guard = Some(write);
                    }
                    {
                        let mut reader_guard = self.websocket_reader.lock().await;
                        *reader_guard = Some(read);
                    }

                    self.connection_state.set_connected(true);
                    self.connection_state.set_reconnecting(false);
                    log_info!("✅ Successfully reconnected to Lighter after {} attempts, conn_id: {}", 
                        attempt, self.connection_id);
                    self.start_message_processor();
                    
                    return Ok(());
                }
                Err(e) => {
                    log_warn!("Reconnection attempt {} failed: {}, conn_id: {}", 
                            attempt, e, self.connection_id);
                }
            }
        }

        log_error!("❌ Failed to reconnect after {} attempts, conn_id: {}", 
            self.max_reconnect_attempts, self.connection_id);
        self.connection_state.set_connected(false);
        self.connection_state.set_reconnecting(false);
        Err(Error::ConnectionFailed("All reconnection attempts failed".to_string()))
    }

    async fn handle_text_message(
        text: &str,
        adapter: &Option<ChannelAdapter>,
        connection_state: &ConnectionState,
        conn_id: usize,
    ) {
        let local_start_time = Utc::now().timestamp_micros() as u64;
        connection_state.update_last_message().await;
        
        let json: Value = match serde_json::from_str(text) {
            Ok(json) => json,
            Err(e) => {
                log_error!("Failed to parse JSON: {}, conn_id: {}", e, conn_id);
                return;
            }
        };

        // Handle different message types
        if let Some(msg_type) = json.get("type").and_then(|v| v.as_str()) {
            match msg_type {
                "update/order_book" => {
                    if let Ok(orderbook) = Self::parse_orderbook_message(&json, local_start_time) {
                        if let Some(adapter) = adapter {
                            if let Err(e) = adapter.process_update(orderbook).await {
                                log_error!("Failed to process orderbook update: {}, conn_id: {}", e, conn_id);
                            }
                        }
                    }
                }
                "subscribed" => {
                    log_info!("Subscription confirmed, conn_id: {}", conn_id);
                }
                _ => {
                    log_debug!("Unhandled message type: {}, conn_id: {}", msg_type, conn_id);
                }
            }
        }
    }

    async fn handle_ping(writer: &Arc<Mutex<Option<SplitSink<WsStream, Message>>>>, data: Vec<u8>) {
        let mut writer_guard = writer.lock().await;
        if let Some(w) = writer_guard.as_mut() {
            if let Err(e) = w.send(Message::Pong(data)).await {
                log_error!("Failed to send pong: {}", e);
            }
        }
    }

    pub fn is_connected(&self) -> bool {
        self.connection_state.is_connected()
    }

    fn parse_orderbook_message(json: &Value, local_start_time: u64) -> Result<OrderbookUpdate, String> {
        let channel = json
            .get("channel")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing channel".to_string())?;

        // Extract market index from channel "order_book:{MARKET_INDEX}"
        let market_index = channel
            .strip_prefix("order_book:")
            .ok_or_else(|| "Invalid channel format".to_string())?
            .to_string();

        let order_book = json
            .get("order_book")
            .ok_or_else(|| "Missing order_book field".to_string())?;

        // Parse bids
        let bids_json = order_book
            .get("bids")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "Missing bids".to_string())?;

        let bids = Self::parse_lighter_levels(bids_json)?;

        // Parse asks
        let asks_json = order_book
            .get("asks")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "Missing asks".to_string())?;

        let asks = Self::parse_lighter_levels(asks_json)?;

        // Lighter doesn't provide explicit timestamp, use current time
        let timestamp = Utc::now().timestamp_millis() as u64;

        Ok(OrderbookUpdate::new(
            channel == "order_book/0",
            ExchangeType::Lighter,
            market_index.clone(),
            market_index,
            UpdateType::Snapshot, // Lighter sends full snapshots
            bids,
            asks,
            timestamp,
            local_start_time,
        ))
    }

    fn parse_lighter_levels(levels_json: &[Value]) -> Result<Vec<OrderbookLevel>, String> {
        let mut levels = Vec::with_capacity(levels_json.len());

        for level in levels_json {
            let price = level
                .get("price")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "Missing price".to_string())?
                .parse::<f64>()
                .map_err(|_| "Cannot parse price".to_string())?;

            let amount = level
                .get("size")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "Missing size".to_string())?
                .parse::<f64>()
                .map_err(|_| "Cannot parse amount".to_string())?;

            levels.push(OrderbookLevel::new(price, amount));
        }

        Ok(levels)
    }
}

