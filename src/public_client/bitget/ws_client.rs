use crate::{log_debug, log_error, log_info, log_warn};
use async_trait::async_trait;
use chrono::Utc;
use futures::SinkExt;
use futures::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream};

use crate::handler::ChannelAdapter;
use crate::error::Error;
use crate::public_client::traits::PublicDataClient;
use crate::types::*;
use futures::stream::{SplitSink, SplitStream};
use std::sync::Arc;
use tokio::sync::Mutex;
use crate::exchange_base::symbol_parser::get_base_symbol_and_multiplier;
use std::time::Duration;

type WsStream = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;


pub const Bitget_WS_PUBLIC_URL: &str = "wss://ws.bitget.com/v2/ws/public";

pub struct BitgetPublicClient {
    connection_id: usize,
    websocket_reader: Arc<Mutex<Option<SplitStream<WsStream>>>>,
    websocket_writer: Arc<Mutex<Option<SplitSink<WsStream, Message>>>>,

    subscribed_symbols: HashMap<String, bool>,
    adapter: Option<ChannelAdapter>,
    is_connected: Arc<Mutex<bool>>,
    last_pong_received: Arc<Mutex<Option<std::time::Instant>>>,
}

#[async_trait]
impl PublicDataClient for BitgetPublicClient {
    fn connection_id(&self) -> usize {
        self.connection_id
    }
    fn set_adapter(&mut self, adapter: ChannelAdapter) {
        self.adapter = Some(adapter);
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        self.connect().await?;
        Ok(())
    }

    async fn subscribe(&mut self, symbols: &[String]) -> Result<(), Error> {
        

        Ok(())
    }

  

  

}

impl BitgetPublicClient {
    pub fn new(connection_id: usize) -> Self {
        Self {
            connection_id,
            websocket_reader: Arc::new(Mutex::new(None)),
            websocket_writer: Arc::new(Mutex::new(None)),
            subscribed_symbols: HashMap::new(),
            adapter: None,
            is_connected: Arc::new(Mutex::new(false)),
            last_pong_received: Arc::new(Mutex::new(None)),
        }
    }
    pub fn set_adapter(&mut self, adapter: ChannelAdapter) {
        self.adapter = Some(adapter);
    }

    async fn connect(&mut self) -> Result<(), Error> {
        log_info!("connecting to Bitget");
        let endpoint = Bitget_WS_PUBLIC_URL;
        let (ws_stream, _) = connect_async(endpoint)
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

        self.start_market_data_processor();
        Ok(())
    }


    fn start_market_data_processor(&mut self) {
        let reader = Arc::clone(&self.websocket_reader);
        let writer = Arc::clone(&self.websocket_writer);
        let adapter = self.adapter.clone();

        tokio::spawn(async move {
            log_info!("Starting Bybit WebSocket reader task");
            let mut reader_guard = reader.lock().await;
            let reader_stream = reader_guard.as_mut().unwrap();

            while let Some(message) = reader_stream.next().await {
                match message {
                    Ok(Message::Text(text)) => {
                        let local_start_time = Utc::now().timestamp_micros() as u64;
                        if let Ok(json) = serde_json::from_str::<Value>(&text) {
                            // Check message type based on topic
                            if let Some(topic) = json.get("topic").and_then(|v| v.as_str()) {
                                if topic.starts_with("orderbook.") {
                                    //  log_info!("Received Bybit orderbook message: {:?}", json);
                                    // Process orderbook message
                                    if let Ok(orderbook) =
                                        Self::parse_orderbook_message(&json,topic.to_string(), local_start_time)
                                    {
                                        if let Some(ref adapter) = adapter {
                                            if let Err(e) = adapter.process_update(orderbook).await {
                                                log_error!("Failed to process orderbook update: {}", e);
                                            }
                                        }
                                        
                                    }
                                } else {
                                    log_debug!("Unhandled Bybit topic: {}", topic);
                                }
                            } else {
                                // Handle subscription responses and other messages
                                if let Some(op) = json.get("op").and_then(|v| v.as_str()) {
                                    if op == "subscribe" {
                                        if let Some(success) =
                                            json.get("success").and_then(|v| v.as_bool())
                                        {
                                            if success {
                                                log_info!("Bybit subscription successful");
                                            } else {
                                                log_error!("Bybit subscription failed: {:?}", json);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Ok(Message::Ping(data)) => {
                        let mut writer_guard = writer.lock().await;
                        if let Some(w) = writer_guard.as_mut() {
                            let _ = w.send(Message::Pong(data)).await;
                            log_debug!("Sent Pong response to Bybit");
                        }
                    }
                    Err(e) => {
                        log_error!("Bybit WebSocket error: {}", e);
                        break;
                    }
                    _ => {
                        log_debug!("Other Bybit message type: {:?}", message);
                    }
                }
            }

            log_warn!("Bybit WebSocket reader task ended");
        });
    }

    // Original parsing methods (unchanged from working version)
    fn parse_orderbook_message(
        json: &Value,
        channel: String,
        local_start_time: u64,
    ) -> Result<OrderbookUpdate, String> {
        let data = json
            .get("data")
            .ok_or_else(|| "Missing data field".to_string())?;

        let inst_id = data
            .get("s")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing symbol".to_string())?
            .to_string();

        let timestamp = json
            .get("ts")
            .and_then(|v| v.as_u64())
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

        let (base_symbol,multiplier) = get_base_symbol_and_multiplier(&inst_id);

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
        )
        .with_metadata(metadata))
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
