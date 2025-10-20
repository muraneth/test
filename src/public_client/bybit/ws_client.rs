use crate::{log_debug, log_error, log_info, log_warn};
use async_trait::async_trait;
use chrono::Utc;
use futures::SinkExt;
use futures::StreamExt;
use serde_json::Value;
use sonic_rs;
// use sonic_rs::Value;
use std::collections::{HashMap, HashSet};
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream};

use crate::error::Error;
use crate::public_client::traits::PublicDataClient;
use crate::handler::{UnifiedAdapter};
use crate::types::*;
use futures::stream::{SplitSink, SplitStream};
use std::sync::Arc;
use tokio::sync::Mutex;
use crate::exchange_base::symbol_parser::get_base_symbol_and_multiplier;
use tokio::time::interval;
use std::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::RwLock;

type WsStream = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

pub const BYBIT_WS_PUBLIC_URL: &str = "wss://stream.bybit.com/v5/public/linear";

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BybitSubscriptionRequest {
    pub op: String,
    pub args: Vec<String>,
    pub req_id: Option<String>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BybitSubscriptionResponse {
    pub success: bool,
    pub ret_msg: String,
    pub conn_id: String,
    pub req_id: Option<String>,
    pub op: String,
}

// Fast parsing: Direct struct deserialization
#[derive(Debug, Clone, serde::Deserialize)]
struct BybitMessage {
    #[serde(default)]
    topic: Option<String>,
    #[serde(default)]
    op: Option<String>,
    #[serde(default)]
    ts: Option<u64>,
    #[serde(default)]
    data: Option<serde_json::Value>,
    #[serde(default)]
    success: Option<bool>,
    #[serde(default)]
    ret_msg: Option<String>,
}

#[derive(Debug, Clone)]
struct ConnectionState {
    is_connected: Arc<AtomicBool>,
    is_reconnecting: Arc<AtomicBool>,
    last_pong_received: Arc<RwLock<Option<u64>>>,

}

impl ConnectionState {
    fn new() -> Self {
        Self {
            is_connected: Arc::new(AtomicBool::new(false)),
            is_reconnecting: Arc::new(AtomicBool::new(false)),
            last_pong_received: Arc::new(RwLock::new(None)),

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

    

    async fn update_last_pong(&self) {
        let now = Utc::now().timestamp_millis() as u64;
        let mut pong_guard = self.last_pong_received.write().await;
        *pong_guard = Some(now);
    }

    async fn get_last_pong(&self) -> Option<u64> {
        let pong_guard = self.last_pong_received.read().await;
        *pong_guard
    }
}

#[derive(Clone)]
pub struct BybitPublicClient {
    connection_id: usize,
    websocket_reader: Arc<Mutex<Option<SplitStream<WsStream>>>>,
    websocket_writer: Arc<Mutex<Option<SplitSink<WsStream, Message>>>>,
    subscribed_symbols: Arc<Mutex<HashSet<String>>>,
    subscribed_funding_symbols: Arc<Mutex<HashSet<String>>>,
    adapter: Option<UnifiedAdapter>,
    
    // Connection management
    connection_state: ConnectionState,
    
    // Configuration
    ping_interval: Duration,
    health_check_interval: Duration,
    max_pong_wait_time: Duration,
    max_reconnect_attempts: u32,
    reconnect_backoff_base: Duration,
}

#[async_trait]
impl PublicDataClient for BybitPublicClient {
    fn connection_id(&self) -> usize {
        self.connection_id
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        self.connect().await?;
        self.start_message_processor();
        self.start_ping_loop();
        self.start_health_monitor();
        Ok(())
    }

    async fn subscribe(&mut self, symbols: &[String]) -> Result<(), Error> {
        let mut websocket_writer_guard = self.websocket_writer.lock().await;
        let writer = websocket_writer_guard.as_mut()
            .ok_or_else(|| Error::ConnectionFailed("No active connection".to_string()))?;

        let args: Vec<String> = symbols
            .iter()
            .filter(|s| !s.contains("-"))
            .map(|s| format!("orderbook.1.{}", s.replace("-", "").to_uppercase()))
            .collect();

        let subscription = BybitSubscriptionRequest {
            op: "subscribe".to_string(),
            args,
            req_id: Some(self.connection_id.to_string()),
        };

        writer
            .send(Message::Text(serde_json::to_string(&subscription).unwrap()))
            .await
            .map_err(|e| Error::SubscriptionFailed(e.to_string()))?;

        // Track subscribed symbols
        {
            let mut subscribed_symbols_guard = self.subscribed_symbols.lock().await;
            for symbol in symbols {
                subscribed_symbols_guard.insert(symbol.clone());
            }
        }

        log_info!("Subscribed to {} Bybit orderbook symbols", symbols.len());
        Ok(())
    }

    
    fn set_adapter(&mut self, adapter: UnifiedAdapter) {
        self.adapter = Some(adapter);
    }
}

impl BybitPublicClient {
    pub fn new(connection_id: usize) -> Self {
        Self {
            connection_id,
            websocket_reader: Arc::new(Mutex::new(None)),
            websocket_writer: Arc::new(Mutex::new(None)),
            subscribed_symbols: Arc::new(Mutex::new(HashSet::new())),
            subscribed_funding_symbols: Arc::new(Mutex::new(HashSet::new())),
            adapter: None,
            connection_state: ConnectionState::new(),
            ping_interval: Duration::from_secs(20),
            health_check_interval: Duration::from_secs(30),
            max_pong_wait_time: Duration::from_secs(60),
            max_reconnect_attempts: 5,
            reconnect_backoff_base: Duration::from_secs(1),
        }
    }


    async fn connect(&mut self) -> Result<(), Error> {
        log_info!("Connecting to Bybit WebSocket, conn_id: {}", self.connection_id);
        
        let (ws_stream, _) = connect_async(BYBIT_WS_PUBLIC_URL)
            .await
            .map_err(|e| Error::ConnectionFailed(e.to_string()))?;

        let (write, read) = ws_stream.split();

        // Store the connections
        {
            let mut writer_guard = self.websocket_writer.lock().await;
            *writer_guard = Some(write);
        }
        {
            let mut reader_guard = self.websocket_reader.lock().await;
            *reader_guard = Some(read);
        }

        // Mark as connected and reset reconnection state
        self.connection_state.set_connected(true);
        self.connection_state.set_reconnecting(false);
       
        log_info!("🔗 Bybit WebSocket connected");


        log_info!("Successfully connected to Bybit WebSocket, conn_id: {}", self.connection_id);
        Ok(())
    }

   
    fn start_message_processor(
        &self
    ) {
        let reader = Arc::clone(&self.websocket_reader);
        let writer = Arc::clone(&self.websocket_writer);
        let adapter = self.adapter.clone();
        let connection_state = self.connection_state.clone();
        let conn_id = self.connection_id;
        tokio::spawn(async move {
            log_info!("Starting Bybit WebSocket message processor, conn_id: {}",conn_id);
            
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
                        Self::handle_text_message(&text, &adapter, &connection_state, conn_id.clone()).await;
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
    

    fn start_ping_loop(&self) {
        let websocket_writer = Arc::clone(&self.websocket_writer);
        let ping_interval = self.ping_interval;
        let conn_id = self.connection_id;
        let connection_state = self.connection_state.clone();

        tokio::spawn(async move {
            let mut ping_timer = interval(ping_interval);
            let mut ping_sequence = 0u64;

            loop {
                ping_timer.tick().await;

               
                
                if !connection_state.is_connected() {
                    log_debug!("Connection not active, pausing ping loop, conn_id: {}", conn_id);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }

                ping_sequence += 1;
                let ping_request = serde_json::json!({"op": "ping"});
                let ping_message = Message::Text(ping_request.to_string());

                let writer_guard_result = tokio::time::timeout(Duration::from_secs(2), websocket_writer.lock()).await;
                if let Ok(mut writer_guard) = writer_guard_result {
                    if let Some(writer) = writer_guard.as_mut() {
                        match writer.send(ping_message).await {
                            Ok(_) => {
                                // log_debug!("🏓 Sent ping #{} to Bybit, conn_id: {}", ping_sequence, conn_id);
                            }
                            Err(e) => {
                                log_error!("Failed to send ping: {}, conn_id: {}", e, conn_id);
                                connection_state.set_connected(false);
                            }
                        }
                    } else {
                        log_debug!("WebSocket writer not available, conn_id: {}", conn_id);
                    }
                } else {
                    log_warn!("Timeout acquiring writer lock for ping, conn_id: {}", conn_id);
                    connection_state.set_connected(false);
                }
            }

            log_info!("Ping loop terminated for conn_id: {}", conn_id);
        });
    }

    fn start_health_monitor(&self) {
        let connection_state = self.connection_state.clone();
        let health_check_interval = self.health_check_interval;
        let max_pong_wait_time = self.max_pong_wait_time;
        let conn_id = self.connection_id;

        let self_clone =self.clone();
        
        tokio::spawn(async move {
            let mut health_timer = interval(health_check_interval);
            
            loop {
                health_timer.tick().await;

                if !connection_state.is_connected() {
                    log_warn!("🔴 Bybit connection unhealthy, conn_id: {}", conn_id);
                    // Connection is down, attempt reconnection if not already in progress
                    if !connection_state.is_reconnecting() {
                        connection_state.set_reconnecting(true);
                        
                        match self_clone.perform_reconnection().await {
                            Ok(_) => {
                                log_info!("Health monitor successfully reconnected, conn_id: {}", conn_id);
                               
                                self_clone.restore_subscriptions().await;
                               
                                // self_clone.restore_funding_subscriptions().await;
                                

                                continue;
                            }
                            Err(e) => {
                                log_error!("Health monitor failed to reconnect: {}, conn_id: {}", e, conn_id);
                            }
                        }
                    }
                    continue;
                }

                // Check if we've received a pong recently
                let last_pong = connection_state.get_last_pong().await;
                let now = Utc::now().timestamp_millis() as u64;
                
                if let Some(last_pong_time) = last_pong {
                    let time_since_last_pong = now - last_pong_time;
                    let max_wait_ms = max_pong_wait_time.as_millis() as u64;
                    
                    if time_since_last_pong > max_wait_ms {
                        log_error!("No pong received for {}ms, marking as disconnected, conn_id: {}", 
                                 time_since_last_pong, conn_id);
                        connection_state.set_connected(false);
                        // Reconnection will be handled on next health check iteration
                    } else {
                        // log_debug!("🟢 Bybit connection healthy, last pong: {}ms ago, conn_id: {}", 
                        //          time_since_last_pong, conn_id);
                    }
                } else {
                    log_debug!("No pong received yet, conn_id: {}", conn_id);
                }
            }

        });
    }
    async fn restore_subscriptions(&self) -> Result<(), Error> {
        let conn_id = self.connection_id;
        let symbols = self.subscribed_symbols.lock().await.iter().cloned().collect::<Vec<String>>();
        let websocket_reader = Arc::clone(&self.websocket_reader);
        let websocket_writer = Arc::clone(&self.websocket_writer);
        if symbols.is_empty() {
            log_info!("No symbols to restore, conn_id: {}", conn_id);
            return Ok(());
        }

        tokio::time::sleep(Duration::from_millis(1000)).await;

        log_info!("Restoring subscriptions, conn_id: {}", conn_id);
    
        let mut websocket_writer_guard = websocket_writer.lock().await;
        let writer = websocket_writer_guard.as_mut()
            .ok_or_else(|| Error::ConnectionFailed("No active connection".to_string()))?;

        let args: Vec<String> = symbols
            .iter()
            .filter(|s| !s.contains("-"))
            .map(|s| format!("orderbook.1.{}", s.replace("-", "").to_uppercase()))
            .collect();

        let subscription = BybitSubscriptionRequest {
            op: "subscribe".to_string(),
            args,
            req_id: Some(conn_id.to_string()),
        };

        writer
            .send(Message::Text(serde_json::to_string(&subscription).unwrap()))
            .await
            .map_err(|e| Error::SubscriptionFailed(e.to_string()))?;

        Ok(())
    }

    async fn restore_funding_subscriptions(&self) -> Result<(), Error> {
        let conn_id = self.connection_id;
        let symbols = self.subscribed_funding_symbols.lock().await.iter().cloned().collect::<Vec<String>>();
        if symbols.is_empty() {
            log_info!("No symbols to restore, conn_id: {}", conn_id);

            return Ok(());
        }

        tokio::time::sleep(Duration::from_millis(1000)).await;

        log_info!("Restoring subscriptions, conn_id: {}", conn_id);
    
        let mut websocket_writer_guard = self.websocket_writer.lock().await;
        let writer = websocket_writer_guard.as_mut()
            .ok_or_else(|| Error::ConnectionFailed("No active connection".to_string()))?;

        let args: Vec<String> = symbols
            .iter()
            .filter(|s| !s.contains("-"))
            .map(|s| format!("tickers.{}", s.replace("-", "").to_uppercase()))
            .collect();

        let subscription = BybitSubscriptionRequest {
            op: "subscribe".to_string(),
            args,
            req_id: Some(conn_id.to_string()),
        };

        writer
            .send(Message::Text(serde_json::to_string(&subscription).unwrap()))
            .await
            .map_err(|e| Error::SubscriptionFailed(e.to_string()))?;    

        Ok(())
    }

    async fn perform_reconnection(
        &self
     
    ) -> Result<(), Error> {
        log_info!("Starting reconnection process, conn_id: {}", self.connection_id);

        // Close existing connections
        {
            let writer_guard_result = tokio::time::timeout(Duration::from_secs(2), self.websocket_writer.lock()).await;
            if let Ok(mut writer_guard) = writer_guard_result {
                if let Some(writer) = writer_guard.as_mut() {
                    let _ = writer.close().await;
                }
                *writer_guard = None;
            }
        }
        {
            let mut reader_guard = self.websocket_reader.lock().await;
            *reader_guard = None;
        }

        // Attempt reconnection with exponential backoff
        for attempt in 1..=self.max_reconnect_attempts {
            

            // Calculate backoff delay
            let delay = self.reconnect_backoff_base * 2_u32.pow(attempt - 1);
            let delay = std::cmp::min(delay, Duration::from_secs(30));

            log_info!("Reconnection attempt {}/{} after {:?}, conn_id: {}", 
                    attempt, self.max_reconnect_attempts, delay, self.connection_id);
            
            tokio::time::sleep(delay).await;

            // Attempt to reconnect
            match connect_async(BYBIT_WS_PUBLIC_URL).await {
                Ok((ws_stream, _)) => {
                    let (write, read) = ws_stream.split();
                    log_info!("✅ Bybit connection established, conn_id: {}", self.connection_id);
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
                    log_info!("✅ Successfully reconnected to Bybit after {} attempts, conn_id: {}", 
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

        log_error!("❌ Failed to reconnect after {} attempts, conn_id: {}", self.max_reconnect_attempts, self.connection_id);
        self.connection_state.set_connected(false);
        self.connection_state.set_reconnecting(false);
        Err(Error::ConnectionFailed("All reconnection attempts failed".to_string()))
    }

    async fn handle_text_message(
        text: &str,
        adapter: &Option<UnifiedAdapter>,
        connection_state: &ConnectionState,
        conn_id: usize,
    ) {
        let local_start_time = Utc::now().timestamp_micros() as u64;
        
        // OPTIMIZED: Parse once with sonic_rs (3-5x faster than serde_json)
        let msg: BybitMessage = match sonic_rs::from_str(text) {
            Ok(msg) => msg,
            Err(e) => {
                log_error!("Failed to parse JSON: {}, conn_id: {}", e, conn_id);
                return;
            }
        };

        // Handle different message types
        if let Some(ref topic) = msg.topic {
            if topic.starts_with("orderbook.") {
 
                if let Ok(orderbook) = Self::parse_orderbook_message(&msg,topic.to_string(), local_start_time) {
                    // Send through channel adapter if available
                    if let Some(adapter) = adapter {
                        if let Err(e) = adapter.process_update(orderbook).await {
                            log_error!("Failed to process orderbook update: {}, conn_id: {}", e, conn_id);
                        }
                    }
                }
            } 
        } else if let Some(ref op) = msg.op {
            match op.as_str() {
                "subscribe" => {
                    if let Some(success) = msg.success {
                        if success {
                            log_info!("Subscription successful, conn_id: {}", conn_id);
                        } else {
                            log_error!("Subscription failed: {:?}, conn_id: {}", msg.ret_msg, conn_id);
                        }
                    }
                }
                "ping" => {
                    connection_state.update_last_pong().await;
                    // log_debug!("🏓 Received pong response from Bybit, conn_id: {}", conn_id);
                }
                _ => {
                    log_debug!("Received message with op: {}, conn_id: {}", op, conn_id);
                }
            }
        }
    }

    async fn handle_ping(writer: &Arc<Mutex<Option<SplitSink<WsStream, Message>>>>, data: Vec<u8>) {
        let mut writer_guard = writer.lock().await;
        if let Some(w) = writer_guard.as_mut() {
            if let Err(e) = w.send(Message::Pong(data)).await {
                log_error!("Failed to send pong: {}", e);
            } else {
                log_debug!("Sent pong response");
            }
        }
    }

    // Public API methods
    pub fn is_connected(&self) -> bool {
        self.connection_state.is_connected()
    }

   

    // Parsing methods
    fn parse_orderbook_message(json: &BybitMessage,channel: String, local_start_time: u64) -> Result<OrderbookUpdate, String> {
        let data = json.data.as_ref().ok_or_else(|| "Missing data field".to_string())?;

        let inst_id = data
            .get("s")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing symbol".to_string())?
            .to_string();

        let timestamp = json
            .ts
            .ok_or_else(|| "Missing timestamp".to_string())?;

        let update_type = if let Some(type_str) = data.get("type").and_then(|v| v.as_str()) {
            match type_str {
                "snapshot" => UpdateType::Snapshot,
                "delta" => UpdateType::Delta,
                _ => UpdateType::Delta,
            }
        } else {
            UpdateType::Snapshot
        };

        let cross_seq = data.get("seq").and_then(|v| v.as_u64());
        let metadata = ExchangeMetadata {
            seq_id: cross_seq.map(|s| s as i64),
            ..Default::default()
        };

        let bids_json = data
            .get("b")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "Missing bids".to_string())?;

        let bids = Self::parse_bybit_price_levels(bids_json)?;

        let asks_json = data
            .get("a")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "Missing asks".to_string())?;

        let asks = Self::parse_bybit_price_levels(asks_json)?;

        let (base_symbol, multiplier) = get_base_symbol_and_multiplier(&inst_id);

        Ok(OrderbookUpdate::new(
            channel == "orderbook.1.tbt",
            ExchangeType::Bybit,
            base_symbol.to_string(),
            inst_id,
            update_type,
            bids,
            asks,
            timestamp,
            local_start_time,
        ).with_metadata(metadata))
    }

    fn parse_bybit_price_levels(levels_json: &[Value]) -> Result<Vec<OrderbookLevel>, String> {
        let mut levels = Vec::with_capacity(levels_json.len());

        for level in levels_json {
            if let Some(level_array) = level.as_array() {
                if level_array.len() >= 2 {
                    let price = level_array[0]
                        .as_str()
                        .ok_or_else(|| "Invalid price format".to_string())?
                        .parse::<f64>()
                        .map_err(|_| "Cannot parse price".to_string())?;

                    let amount = level_array[1]
                        .as_str()
                        .ok_or_else(|| "Invalid amount format".to_string())?
                        .parse::<f64>()
                        .map_err(|_| "Cannot parse amount".to_string())?;

                    levels.push(OrderbookLevel::new(price, amount));
                }
            }
        }

        Ok(levels)
    }

}