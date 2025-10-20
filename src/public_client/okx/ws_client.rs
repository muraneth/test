use crate::handler::UnifiedAdapter;
use crate::error::Error;
use crate::public_client::traits::PublicDataClient;
use crate::types::*;
use crate::{log_debug, log_error, log_info, log_warn};
use async_trait::async_trait;
use chrono::Utc;
use futures::stream::{SplitSink, SplitStream};
use futures::SinkExt;
use futures::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};
use crate::exchange_base::okx::get_base_symbol;
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::RwLock;

type WsStream = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

// API endpoints
pub const OKX_WS_PUBLIC_URL: &str = "wss://ws.okx.com:8443/ws/v5/public";
pub const OKX_REST_BASE_URL: &str = "https://www.okx.com/api/v5";

// Message types
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct OKXSubscriptionRequest {
    pub op: String, // "subscribe" or "unsubscribe"
    pub args: Vec<OKXChannel>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct OKXChannel {
    pub channel: String,
    pub instId: String,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct OKXResponse<T> {
    pub event: String,
    pub code: String,
    pub msg: Option<String>,
    pub data: Option<Vec<T>>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct OKXOrderbookData {
    pub asks: Vec<[String; 4]>, // price, size, liquidated orders, orders
    pub bids: Vec<[String; 4]>,
    pub ts: String,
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
pub struct OkxPublicClient {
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

impl OkxPublicClient {
    pub fn new(connection_id: usize, adapter: Option<UnifiedAdapter>) -> Self {
        Self {
            connection_id,
            websocket_reader: Arc::new(Mutex::new(None)),
            websocket_writer: Arc::new(Mutex::new(None)),
            subscribed_symbols: Arc::new(Mutex::new(HashSet::new())),
            subscribed_funding_symbols: Arc::new(Mutex::new(HashSet::new())),
            adapter,
            connection_state: ConnectionState::new(),
            ping_interval: Duration::from_secs(20),
            health_check_interval: Duration::from_secs(30),
            max_pong_wait_time: Duration::from_secs(60),
            max_reconnect_attempts: 5,
            reconnect_backoff_base: Duration::from_secs(1),
        }
    }

    async fn connect(&mut self) -> Result<(), Error> {
        log_info!("Connecting to OKX WebSocket, conn_id: {}", self.connection_id);
        
        let (ws_stream, _) = connect_async(OKX_WS_PUBLIC_URL)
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

        log_info!("Successfully connected to OKX WebSocket, conn_id: {}", self.connection_id);
        Ok(())
    }

    fn start_message_processor(&self) {
        let reader = Arc::clone(&self.websocket_reader);
        let writer = Arc::clone(&self.websocket_writer);
        let adapter = self.adapter.clone();
        let connection_state = self.connection_state.clone();
        let conn_id = self.connection_id;

        tokio::spawn(async move {
            log_info!("Starting OKX WebSocket message processor, conn_id: {}", conn_id);
            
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
                        Self::handle_ping(&writer, data, conn_id).await;
                    }
                    Some(Ok(Message::Pong(_))) => {
                        log_debug!("Received pong from OKX, conn_id: {}", conn_id);
                        connection_state.update_last_pong().await;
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
                let ping_message = Message::Text("ping".to_string());

                let mut writer_guard = websocket_writer.lock().await;
                if let Some(writer) = writer_guard.as_mut() {
                    match writer.send(ping_message).await {
                        Ok(_) => {
                            // log_debug!("🏓 Sent ping #{} to OKX, conn_id: {}", ping_sequence, conn_id);
                        }
                        Err(e) => {
                            log_error!("Failed to send ping: {}, conn_id: {}", e, conn_id);
                            connection_state.set_connected(false);
                        }
                    }
                } else {
                    log_debug!("WebSocket writer not available, conn_id: {}", conn_id);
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
        let websocket_reader = Arc::clone(&self.websocket_reader);
        let websocket_writer = Arc::clone(&self.websocket_writer);
        let max_reconnect_attempts = self.max_reconnect_attempts;
        let reconnect_backoff_base = self.reconnect_backoff_base;
        let subscribed_symbols = Arc::clone(&self.subscribed_symbols);
        let subscribed_funding_symbols = Arc::clone(&self.subscribed_funding_symbols);
        let self_clone = Arc::new(self.clone());
        tokio::spawn(async move {
            let mut health_timer = interval(health_check_interval);
            
            loop {
                health_timer.tick().await;

                
                if !connection_state.is_connected() {
                    log_warn!("🔴 OKX connection unhealthy, conn_id: {}", conn_id);
                    // Connection is down, attempt reconnection if not already in progress
                    if !connection_state.is_reconnecting() {
                        connection_state.set_reconnecting(true);
                        
                        // Perform reconnection directly here
                        match self_clone.perform_reconnection().await {
                            Ok(_) => {
                                log_info!("Health monitor successfully reconnected, conn_id: {}", conn_id);
                                
                                // Restore subscriptions
                                let symbols_to_resubscribe = {
                                    let symbols_guard = subscribed_symbols.lock().await;
                                    symbols_guard.iter().cloned().collect::<Vec<String>>()
                                };
                               let _= self_clone.restore_subscriptions().await;
                                
                                let funding_symbols_to_resubscribe = {
                                    let funding_guard = subscribed_funding_symbols.lock().await;
                                    funding_guard.iter().cloned().collect::<Vec<String>>()
                                };
                                
                                log_info!("Restored {} orderbook and {} funding symbols, conn_id: {}", 
                                         symbols_to_resubscribe.len(), funding_symbols_to_resubscribe.len(), conn_id);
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
                        // log_debug!("🟢 OKX connection healthy, last pong: {}ms ago, conn_id: {}", 
                        //          time_since_last_pong, conn_id);
                    }
                } else {
                    log_debug!("No pong received yet, conn_id: {}", conn_id);
                }
            }
            
            log_info!("Health monitor terminated for conn_id: {}", conn_id);
        });
    }

    async fn restore_subscriptions(
        &self
    ) -> Result<(), Error> {
        let conn_id = self.connection_id;
        let symbols = self.subscribed_symbols.lock().await.iter().cloned().collect::<Vec<String>>();
        let websocket_writer = Arc::clone(&self.websocket_writer);
        if symbols.is_empty() {
            log_info!("No symbols to restore, conn_id: {}", conn_id);
            return Ok(());
        }

        tokio::time::sleep(Duration::from_millis(1000)).await;

        log_info!("Restoring orderbook subscriptions, conn_id: {}", conn_id);
    
        let mut websocket_writer_guard = websocket_writer.lock().await;
        let writer = websocket_writer_guard.as_mut()
            .ok_or_else(|| Error::ConnectionFailed("No active connection".to_string()))?;

        // Subscribe to both bbo-tbt and books channels
        let mut args: Vec<OKXChannel> = Vec::new();
        
        for symbol in symbols {
            // Best bid/offer tick-by-tick
            args.push(OKXChannel {
                channel: "bbo-tbt".to_string(),
                instId: symbol.clone(),
            });
            
            // Full orderbook
            args.push(OKXChannel {
                channel: "books".to_string(),
                instId: symbol.clone(),
            });
        }

        let subscription = OKXSubscriptionRequest {
            op: "subscribe".to_string(),
            args,
        };
        // log_info!("{:#?}", subscription);

        writer
            .send(Message::Text(serde_json::to_string(&subscription).unwrap()))
            .await
            .map_err(|e| Error::SubscriptionFailed(e.to_string()))?;

        Ok(())
    }


    async fn perform_reconnection( &self
) -> Result<(), Error> {
        let conn_id = self.connection_id;
        let websocket_reader = Arc::clone(&self.websocket_reader);
        let websocket_writer = Arc::clone(&self.websocket_writer);
        let connection_state = self.connection_state.clone();
        let max_attempts = self.max_reconnect_attempts;
        let backoff_base = self.reconnect_backoff_base;
        log_info!("Starting reconnection process, conn_id: {}", conn_id);


        // Close existing connections
        {
            let mut writer_guard = websocket_writer.lock().await;
            if let Some(writer) = writer_guard.as_mut() {
                let _ = writer.close().await;
            }
            *writer_guard = None;
        }
        {
            let mut reader_guard = websocket_reader.lock().await;
            *reader_guard = None;
        }

        // Attempt reconnection with exponential backoff
        for attempt in 1..=max_attempts {
           

            // Calculate backoff delay
            let delay = backoff_base * 2_u32.pow(attempt - 1);
            let delay = std::cmp::min(delay, Duration::from_secs(30));
            
            log_info!("Reconnection attempt {}/{} after {:?}, conn_id: {}", 
                    attempt, max_attempts, delay, conn_id);
            
            tokio::time::sleep(delay).await;

            // Attempt to reconnect
            match connect_async(OKX_WS_PUBLIC_URL).await {
                Ok((ws_stream, _)) => {
                    let (write, read) = ws_stream.split();
                    
                    {
                        let mut writer_guard = websocket_writer.lock().await;
                        *writer_guard = Some(write);
                    }
                    {
                        let mut reader_guard = websocket_reader.lock().await;
                        *reader_guard = Some(read);
                    }

                    connection_state.set_connected(true);
                    connection_state.set_reconnecting(false);
                    log_info!("✅ Successfully reconnected to OKX after {} attempts, conn_id: {}", 
                    attempt, conn_id);
                    // Restart message processor
                    self.start_message_processor();

                    
                  
                    return Ok(());
                }
                Err(e) => {
                    log_warn!("Reconnection attempt {} failed: {}, conn_id: {}", 
                            attempt, e, conn_id);
                }
            }
        }

        log_error!("❌ Failed to reconnect after {} attempts, conn_id: {}", max_attempts, conn_id);
        connection_state.set_connected(false);
        connection_state.set_reconnecting(false);
        Err(Error::ConnectionFailed("All reconnection attempts failed".to_string()))
    }

    async fn handle_text_message(
        text: &str,
        adapter: &Option<UnifiedAdapter>,
        connection_state: &ConnectionState,
        conn_id: usize,
    ) {
        let local_start_time = Utc::now().timestamp_micros() as u64;
        
        // Handle simple text messages
        if text == "ping" {
            // log_debug!("🏓 Received text ping from OKX, conn_id: {}", conn_id);
            return;
        }
        if text == "pong" {
            // log_debug!("🏓Received text pong from OKX, conn_id: {}", conn_id);
            connection_state.update_last_pong().await;
            return;
        }

        let json: Value = match serde_json::from_str(text) {
            Ok(json) => json,
            Err(e) => {
                log_error!("Failed to parse JSON: {}, conn_id: {}", e, conn_id);
                return;
            }
        };

        // Handle different message types
        if let Some(arg) = json.get("arg") {
            if let Some(channel) = arg.get("channel").and_then(|v| v.as_str()) {
                match channel {
                    "bbo-tbt" | "books" => {
                        // Handle both bbo-tbt (best bid/offer) and books (full orderbook)
                        if let Ok(orderbook) = Self::parse_orderbook_message(&json,channel.to_string(), local_start_time) {
                            if let Some(adapter) = adapter {
                                if let Err(e) = adapter.process_update(orderbook).await {
                                    log_error!("Failed to process orderbook update: {}, conn_id: {}", e, conn_id);
                                }
                            }
                        }
                    }
                   
                    _ => {
                        log_debug!("Unhandled channel: {}, conn_id: {}", channel, conn_id);
                    }
                }
            }
        } else if let Some(event) = json.get("event").and_then(|v| v.as_str()) {
            match event {
                "subscribe" => {
                    if let Some(code) = json.get("code").and_then(|v| v.as_str()) {
                        if code == "0" {
                            log_info!("Subscription successful, conn_id: {}", conn_id);
                        } else {
                            log_error!("Subscription failed: {:?}, conn_id: {}", json, conn_id);
                        }
                    }
                }
                _ => {
                    log_debug!("Received event: {}, conn_id: {}", event, conn_id);
                }
            }
        }
    }

    async fn handle_ping(
        writer: &Arc<Mutex<Option<SplitSink<WsStream, Message>>>>,
        data: Vec<u8>,
        conn_id: usize,
    ) {
        let mut writer_guard = writer.lock().await;
        if let Some(w) = writer_guard.as_mut() {
            if let Err(e) = w.send(Message::Pong(data)).await {
                log_error!("Failed to send pong: {}, conn_id: {}", e, conn_id);
            } else {
                log_debug!("Sent pong response, conn_id: {}", conn_id);
            }
        }
    }

    // Public API methods
    pub fn is_connected(&self) -> bool {
        self.connection_state.is_connected()
    }

   
    // Existing parsing methods remain the same...
    fn parse_orderbook_message(
        json: &Value,
        channel: String,
        local_start_time: u64,
    ) -> Result<OrderbookUpdate, String> {
        // Extract arg field to get symbol and channel info
        let arg = json
            .get("arg")
            .ok_or_else(|| "Missing arg field".to_string())?;

        let inst_id = arg
            .get("instId")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing instrument ID".to_string())?
            .to_string();

        // Extract data array (OKX wraps orderbook data in an array)
        let data = json
            .get("data")
            .and_then(|v| v.as_array())
            .and_then(|arr| arr.get(0))
            .ok_or_else(|| "Missing data field".to_string())?;
        let action =  json.get("action").and_then(|v| v.as_str())   ;

        // Parse timestamp
        let timestamp_str = data
            .get("ts")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing timestamp".to_string())?;

        let timestamp = timestamp_str
            .parse::<u64>()
            .map_err(|_| "Invalid timestamp format".to_string())?;


        let prev_seq_id = data.get("prevSeqId").and_then(|v| v.as_i64());
        let seq_id = data.get("seqId").and_then(|v| v.as_i64());
        // println!("action: {:?}, channel: {:?}, prev_seq_id: {:?}, seq_id: {:?}", action, channel, prev_seq_id, seq_id);
        // 将 bbo-tbt 视为增量数据
        let update_type = if  channel == "bbo-tbt"||  (channel == "books" && action == Some("update")) 
        {
            UpdateType::Delta
        } else {
            UpdateType::Snapshot
        };

        // Create OKX-specific metadata
        let checksum = data
            .get("checksum")
            .and_then(|v| v.as_i64())
            .map(|v| v as i32);
        let metadata = ExchangeMetadata {
            checksum,
            seq_id,
            prev_seq_id,
            ..Default::default()
        };

        // Parse bids
        let bids_json = data
            .get("bids")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "Missing bids".to_string())?;

        let bids = Self::parse_okx_price_levels(bids_json)?;

        // Parse asks
        let asks_json = data
            .get("asks")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "Missing asks".to_string())?;

        let asks = Self::parse_okx_price_levels(asks_json)?;
        let base_symbol = get_base_symbol(&inst_id);
        Ok(OrderbookUpdate::new(
            channel == "bbo-tbt",
            ExchangeType::OKX,
            base_symbol,
            inst_id,
            update_type,
            bids,
            asks,
            timestamp,
            local_start_time,
        )
        .with_metadata(metadata))
    }

    /// Parse OKX price levels from JSON array
    fn parse_okx_price_levels(levels_json: &[Value]) -> Result<Vec<OrderbookLevel>, String> {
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

#[async_trait]
impl PublicDataClient for OkxPublicClient {
    fn connection_id(&self) -> usize {
        self.connection_id
    }
    fn set_adapter(&mut self, adapter: UnifiedAdapter) {
        self.adapter = Some(adapter);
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

        // Subscribe to both bbo-tbt and books channels
        let mut args: Vec<OKXChannel> = Vec::new();
        
        for symbol in symbols {
            // Best bid/offer tick-by-tick
            args.push(OKXChannel {
                channel: "bbo-tbt".to_string(),
                instId: symbol.clone(),
            });
            
            // Full orderbook
            args.push(OKXChannel {
                channel: "books".to_string(),
                instId: symbol.clone(),
            });
        }

        let subscription = OKXSubscriptionRequest {
            op: "subscribe".to_string(),
            args,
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

        log_info!("Subscribed to {} OKX orderbook symbols", symbols.len());
        Ok(())
    }

   
}