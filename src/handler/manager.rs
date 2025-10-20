use crate::error::Error;
use crate::handler::config::StreamConfig;
use crate::handler::ChannelAdapter;
use crate::handler::symbol_formatter::format_symbols_for_exchange;
use crate::types::events::OrderbookEvent;
use crate::types::exchange::ExchangeType;
use crate::types::orderbook::LocalOrderbook;
use crate::public_client::traits::Exchange;
use crate::public_client::bybit::exchange::BybitExchange;
use crate::public_client::okx::exchange::OkxExchange;
use crate::public_client::bitget::exchange::BitgetExchange;
use crate::public_client::hyperliquid::exchange::HyperliquidExchange;
use crate::public_client::lighter::exchange::LighterExchange;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio::sync::Mutex;

/// Main manager for orderbook streaming
/// This is the entry point for external projects using this library
pub struct OrderbookStreamManager {
    config: StreamConfig,
    sender: mpsc::Sender<OrderbookEvent>,
    local_orderbooks: Arc<Mutex<HashMap<String, LocalOrderbook>>>,
    is_running: Arc<Mutex<bool>>,
    shutdown_senders: Arc<Mutex<Vec<oneshot::Sender<()>>>>,
}

impl OrderbookStreamManager {
    /// Create a new OrderbookStreamManager with a user-provided channel sender
    /// 
    /// # Arguments
    /// * `config` - Configuration for the stream
    /// * `sender` - The sender end of an mpsc channel where events will be sent
    /// 
    /// # Returns
    /// A new OrderbookStreamManager instance
    pub fn new(config: StreamConfig, sender: mpsc::Sender<OrderbookEvent>) -> Result<Self, Error> {
        config.validate().map_err(|e| Error::InvalidParameters(e))?;
        
        Ok(Self {
            config,
            sender,
            local_orderbooks: Arc::new(Mutex::new(HashMap::new())),
            is_running: Arc::new(Mutex::new(false)),
            shutdown_senders: Arc::new(Mutex::new(Vec::new())),
        })
    }
    
    /// Create a channel pair and return (manager, receiver)
    /// This is a convenience method for creating both the manager and receiver
    /// 
    /// # Arguments
    /// * `config` - Configuration for the stream
    /// 
    /// # Returns
    /// A tuple of (OrderbookStreamManager, Receiver) for consuming events
    pub fn create_with_channel(
        config: StreamConfig,
    ) -> Result<(Self, mpsc::Receiver<OrderbookEvent>), Error> {
        let (sender, receiver) = mpsc::channel(config.channel_buffer_size);
        let manager = Self::new(config, sender)?;
        Ok((manager, receiver))
    }
    

    /// Start streaming orderbook data
    /// This will connect to all configured exchanges and start sending events
    pub async fn start(&mut self) -> Result<(), Error> {
        let mut is_running = self.is_running.lock().await;
        if *is_running {
            return Err(Error::InvalidParameters(
                "Stream is already running".to_string(),
            ));
        }
        *is_running = true;
        drop(is_running);
        
        // Initialize local orderbooks
        let mut orderbooks = self.local_orderbooks.lock().await;
        for exchange in &self.config.exchanges {
            for symbol in &self.config.symbols {
                let key = format!("{}:{}", exchange, symbol);
                orderbooks.insert(
                    key,
                    LocalOrderbook::new(*exchange, symbol.clone(), symbol.clone(),5),
                );
            }
        }
        drop(orderbooks);
        
        // Start exchange connections
        for exchange_type in &self.config.exchanges {
            let adapter = ChannelAdapter::new(
                *exchange_type,
                self.sender.clone(),
               
            );
            
            // Format symbols for this specific exchange
            let formatted_symbols = format_symbols_for_exchange(&self.config.symbols, *exchange_type);
            let connections = self.config.connections_per_exchange;
            
            // Create shutdown channel for this exchange
            let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
            self.shutdown_senders.lock().await.push(shutdown_tx);
            
            match exchange_type {
                ExchangeType::Bybit => {
                    let mut exchange = BybitExchange::new()
                        .init_public_clients(connections, Some(adapter));
                    
                    tokio::spawn(async move {
                        if let Err(e) = exchange.initialization().await {
                            eprintln!("Bybit initialization error: {}", e);
                            return;
                        }
                        
                        if let Err(e) = exchange.subscribe_market_data(&formatted_symbols).await {
                            eprintln!("Bybit subscription error: {}", e);
                        }
                        
                        // Keep exchange alive until shutdown signal
                        let _ = shutdown_rx.await;
                    });
                }
                ExchangeType::OKX => {
                    let mut exchange = OkxExchange::new()
                        .init_public_clients(connections, Some(adapter));
                    
                    tokio::spawn(async move {
                        if let Err(e) = exchange.initialization().await {
                            eprintln!("OKX initialization error: {}", e);
                            return;
                        }
                        
                        if let Err(e) = exchange.subscribe_market_data(&formatted_symbols).await {
                            eprintln!("OKX subscription error: {}", e);
                        }
                        
                        // Keep exchange alive until shutdown signal
                        let _ = shutdown_rx.await;
                    });
                }
                ExchangeType::Bitget => {
                    let mut exchange = BitgetExchange::new()
                        .init_public_clients(connections, Some(adapter));
                    
                    tokio::spawn(async move {
                        if let Err(e) = exchange.initialization().await {
                            eprintln!("Bitget initialization error: {}", e);
                            return;
                        }
                        
                        if let Err(e) = exchange.subscribe_market_data(&formatted_symbols).await {
                            eprintln!("Bitget subscription error: {}", e);
                        }
                        
                        // Keep exchange alive until shutdown signal
                        let _ = shutdown_rx.await;
                    });
                }
                ExchangeType::Hyperliquid => {
                    let mut exchange = HyperliquidExchange::new()
                        .init_public_clients(connections, Some(adapter));
                    
                    tokio::spawn(async move {
                        if let Err(e) = exchange.initialization().await {
                            eprintln!("Hyperliquid initialization error: {}", e);
                            return;
                        }
                        
                        if let Err(e) = exchange.subscribe_market_data(&formatted_symbols).await {
                            eprintln!("Hyperliquid subscription error: {}", e);
                        }
                        
                        // Keep exchange alive until shutdown signal
                        let _ = shutdown_rx.await;
                    });
                }
                ExchangeType::Lighter => {
                    let mut exchange = LighterExchange::new()
                        .init_public_clients(connections, Some(adapter));
                    
                    tokio::spawn(async move {
                        if let Err(e) = exchange.initialization().await {
                            eprintln!("Lighter initialization error: {}", e);
                            return;
                        }
                        
                        if let Err(e) = exchange.subscribe_market_data(&formatted_symbols).await {
                            eprintln!("Lighter subscription error: {}", e);
                        }
                        
                        // Keep exchange alive until shutdown signal
                        let _ = shutdown_rx.await;
                    });
                }
                ExchangeType::Binance => {
                    eprintln!("Binance support not yet implemented");
                }
            }
        }
        
        Ok(())
    }
    
    /// Stop streaming and close connections
    pub async fn stop(&mut self) -> Result<(), Error> {
        let mut is_running = self.is_running.lock().await;
        if !*is_running {
            return Ok(());
        }
        *is_running = false;
        
        // Send shutdown signals to all exchange tasks
        let mut senders = self.shutdown_senders.lock().await;
        for sender in senders.drain(..) {
            let _ = sender.send(()); // Signal shutdown
        }
        drop(senders);
        
        // Send disconnection events
        for exchange in &self.config.exchanges {
            let _ = self
                .sender
                .send(OrderbookEvent::ConnectionStatus {
                    exchange: *exchange,
                    connected: false,
                    message: "Disconnected".to_string(),
                })
                .await;
        }
        
        Ok(())
    }
    
    /// Check if the stream is currently running
    pub async fn is_running(&self) -> bool {
        *self.is_running.lock().await
    }
    
    /// Get a snapshot of a specific orderbook
    pub async fn get_orderbook_snapshot(
        &self,
        exchange: ExchangeType,
        symbol: &str,
    ) -> Option<LocalOrderbook> {
        let key = format!("{}:{}", exchange, symbol);
        self.local_orderbooks.lock().await.get(&key).cloned()
    }
    
    /// Get all current orderbook snapshots
    pub async fn get_all_snapshots(&self) -> HashMap<String, LocalOrderbook> {
        self.local_orderbooks.lock().await.clone()
    }
    
    /// Internal method to send events to the channel
    pub(crate) async fn send_event(&self, event: OrderbookEvent) -> Result<(), Error> {
        self.sender
            .send(event)
            .await
            .map_err(|e| Error::ChannelClosed(e.to_string()))
    }
    
    /// Get a reference to the configuration
    pub fn config(&self) -> &StreamConfig {
        &self.config
    }
}

