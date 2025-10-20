use crate::types::exchange::ExchangeType;
use chrono::Utc;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct OrderbookLevel {
    pub price: f64,
    pub amount: f64,
}

impl OrderbookLevel {
    pub fn new(price: f64, amount: f64) -> Self {
        Self { price, amount }
    }

    pub fn is_empty(&self) -> bool {
        self.amount == 0.0
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum UpdateType {
    Snapshot,
    Delta,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExchangeMetadata {
    pub first_update_id: Option<u64>,
    pub final_update_id: Option<u64>,
    pub checksum: Option<i32>,
    pub seq_id: Option<i64>,
    pub prev_seq_id: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderbookUpdate {
    pub is_top_level: bool,
    pub exchange_type: ExchangeType,
    pub symbol: String,
    pub inst_id: String,
    pub update_type: UpdateType,
    pub bids: Vec<OrderbookLevel>,
    pub asks: Vec<OrderbookLevel>,
    pub exchange_timestamp: u64,
    pub local_timestamp_micros: u64,
    pub metadata: ExchangeMetadata,
}

impl OrderbookUpdate {
    pub fn new(
        is_top_level: bool,
        exchange_type: ExchangeType,
        base_symbol: String,
        inst_id: String,
        update_type: UpdateType,
        bids: Vec<OrderbookLevel>,
        asks: Vec<OrderbookLevel>,
        timestamp: u64,
        local_timestamp_micros: u64,
    ) -> Self {

        Self {
            is_top_level,
            exchange_type,
            symbol: base_symbol,
            inst_id,
            update_type,
            bids,
            asks,
            exchange_timestamp: timestamp,
            local_timestamp_micros,
            metadata: ExchangeMetadata::default(),
        }
    }

    pub fn with_metadata(mut self, metadata: ExchangeMetadata) -> Self {
        self.metadata = metadata;
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalOrderbook {
    pub exchange_type: ExchangeType,
    pub symbol: String,
    pub inst_id: String,
    pub bids: Vec<OrderbookLevel>,
    pub asks: Vec<OrderbookLevel>,
    pub last_update_exchange_timestamp: u64,
    pub last_update_local_timestamp_micros: u64,
    pub last_update_id: Option<u64>,
    pub is_initialized: bool,
    pub level: usize,
}

impl LocalOrderbook {
    pub fn new(exchange_type: ExchangeType, symbol: String, inst_id: String, level: usize) -> Self {
        Self {
            exchange_type,
            symbol,
            inst_id,
            bids: Vec::new(),
            asks: Vec::new(),
            last_update_exchange_timestamp: 0,
            last_update_local_timestamp_micros: 0,
            last_update_id: None,
            is_initialized: false,
            level,
        }
    }
   

    pub fn apply_update(&mut self, update: OrderbookUpdate) -> Result<(), String> {
        match update.update_type {
            UpdateType::Snapshot => 
            {
                println!("apply snapshot");
                self.apply_snapshot(update)
            },
            UpdateType::Delta => {
                if !self.is_initialized {
                    return Err("Cannot apply delta before snapshot".to_string());
                }
                println!("apply delta");
                self.apply_delta(update)
            }
        }?;

        // Log the orderbook state after update
        // println!("Orderbook after update for {} {}:", self.exchange_type, self.symbol);
        // println!("Bids:");
        // for (i, bid) in self.bids.iter().enumerate() {
        //     if let Some(level) = bid {
        //         println!("  {}: Price: {}, Amount: {}", i + 1, level.price, level.amount);
        //     }
        // }
        // println!("Asks:");
        // for (i, ask) in self.asks.iter().enumerate() {
        //     if let Some(level) = ask {
        //         println!("  {}: Price: {}, Amount: {}", i + 1, level.price, level.amount);
        //     }
        // }
        // println!("Last update timestamp: {}", self.last_update_timestamp);
        // println!("Last update ID: {:?}", self.last_update_id);
        // println!("Is initialized: {}", self.is_initialized);
        // println!("---");

        Ok(())
    }

    fn apply_snapshot(&mut self, update: OrderbookUpdate) -> Result<(), String> {
        // Clear and rebuild orderbook

        self.bids.clear();
        self.asks.clear();

        // Sort bids descending (highest first)
        let mut sorted_bids = update.bids;
        sorted_bids.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap());
        self.bids = sorted_bids.into_iter()
            .filter(|bid| bid.amount > 0.0)
            .take(self.level)
            .collect();

        // Sort asks ascending (lowest first)
        let mut sorted_asks = update.asks;
        sorted_asks.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());
        self.asks = sorted_asks.into_iter()
            .filter(|ask| ask.amount > 0.0)
            .take(self.level)
            .collect();

        self.last_update_exchange_timestamp = update.exchange_timestamp;
        if let Some(final_id) = update.metadata.final_update_id {
            self.last_update_id = Some(final_id);
        }
        self.last_update_local_timestamp_micros = update.local_timestamp_micros;
        self.is_initialized = true;
        // self.mid_price = (self.bids[0].unwrap().price + self.asks[0].unwrap().price) / 2.0;
        Ok(())
    }
    // fn apply_snapshot_level5(&mut self, update: OrderbookUpdate) -> Result<(), String> {
    //     self.bids = [None; 5];
    //     self.asks = [None; 5];

    //     let mut sorted_bids = update.bids;
    //     sorted_bids.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap());
    //     for (i, bid) in sorted_bids.iter().take(5).enumerate() {
    //         if bid.amount > 0.0 {
    //             self.bids[i] = Some(*bid);
    //         }
    //     }

    //     let mut sorted_asks = update.asks;
    //     sorted_asks.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());
    //     for (i, ask) in sorted_asks.iter().take(5).enumerate() {
    //         if ask.amount > 0.0 {
    //             self.asks[i] = Some(*ask);
    //         }
    //     }

    //     self.last_update_exchange_timestamp = update.exchange_timestamp;
    //     if let Some(final_id) = update.metadata.final_update_id {
    //         self.last_update_id = Some(final_id);
    //     }
    //     self.last_update_local_timestamp_micros = update.local_timestamp_micros;
    //     self.is_initialized = true;
    //     Ok(())
    // }

    fn apply_delta(&mut self, update: OrderbookUpdate) -> Result<(), String> {
        if update.is_top_level {
            println!("apply top level");
            self.apply_top_level(update)?;
            return Ok(());
        }
        // Apply bid updates
        for bid_update in update.bids {
            if bid_update.is_empty() {
                // println!("remove bid level: {}", bid_update.price);
                self.remove_bid_level(bid_update.price);
            } else {
                // println!("update bid level: {}", bid_update.price);
                self.update_bid_level(bid_update);
            }
        }

        // Apply ask updates
        for ask_update in update.asks {
            if ask_update.is_empty() {
                // println!("remove ask level: {}", ask_update.price);
                self.remove_ask_level(ask_update.price);
            } else {
                // println!("update ask level: {}", ask_update.price);
                self.update_ask_level(ask_update);
            }
        }

        self.sort_and_truncate();
        self.last_update_exchange_timestamp = update.exchange_timestamp;
        self.last_update_local_timestamp_micros = update.local_timestamp_micros;
        if let Some(final_id) = update.metadata.final_update_id {
            self.last_update_id = Some(final_id);
        }
        Ok(())
    }
    fn apply_top_level(&mut self, update: OrderbookUpdate) -> Result<(), String> {
       // direct set the first 1  level  data
       self.bids[0] = update.bids[0];
       self.asks[0] = update.asks[0];
       self.last_update_exchange_timestamp = update.exchange_timestamp;
       if let Some(final_id) = update.metadata.final_update_id {
           self.last_update_id = Some(final_id);
       }
       self.last_update_local_timestamp_micros = update.local_timestamp_micros;
       self.is_initialized = true;
       Ok(())
    }

    fn remove_bid_level(&mut self, price: f64) {
        self.bids.retain(|level| (level.price - price).abs() >= f64::EPSILON);
    }

    fn update_bid_level(&mut self, new_bid: OrderbookLevel) {
        // Update existing level or add new one
        if let Some(level) = self.bids.iter_mut()
            .find(|level| (level.price - new_bid.price).abs() < f64::EPSILON) {
            level.amount = new_bid.amount;
        } else {
            self.bids.push(new_bid);
        }
    }

    fn remove_ask_level(&mut self, price: f64) {
        self.asks.retain(|level| (level.price - price).abs() >= f64::EPSILON);
    }

    fn update_ask_level(&mut self, new_ask: OrderbookLevel) {
        // Update existing level or add new one
        if let Some(level) = self.asks.iter_mut()
            .find(|level| (level.price - new_ask.price).abs() < f64::EPSILON) {
            level.amount = new_ask.amount;
        } else {
            self.asks.push(new_ask);
        }
    }

    fn sort_and_truncate(&mut self) {
        // Sort bids descending (highest first)
        self.bids.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap());
        self.bids.truncate(self.level);

        // Sort asks ascending (lowest first)
        self.asks.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());
        self.asks.truncate(self.level);
    }

    pub fn get_best_bid(&self) -> Option<(f64, f64)> {
        self.bids.first().map(|level| (level.price, level.amount))
    }

    pub fn get_best_ask(&self) -> Option<(f64, f64)> {
        self.asks.first().map(|level| (level.price, level.amount))
    }

    pub fn is_valid(&self) -> bool {
        if self.is_initialized && !self.bids.is_empty() && !self.asks.is_empty() {
            // let now = chrono::Utc::now().timestamp_millis() as u64;
            // return  now.saturating_sub(self.last_update_exchange_timestamp) <= 200; // 时间少于200ms
            return true;
        }
        false
    }
}

// pub struct PriceSpreadSeries {
//     pub symbol: String,
//     pub ask_prices: Vec<f64>,
//     pub bid_prices: Vec<f64>,
//     pub spread_pcts: Vec<f64>,
//     pub spreads: Vec<f64>,
//     pub last_update_exchange_timestamp: u64,
//     pub last_update_local_timestamp_micros: u64,

//     pub is_initialized: bool,
// }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceSpreadUnit {
    pub symbol: String,
    pub timestamp: u64,
    pub mid_price_a: f64,
    pub mid_price_b: f64,
    // pub exchange_a_ask: f64,
    // pub exchange_a_bid: f64,
    // pub exchange_b_ask: f64,
    // pub exchange_b_bid: f64,
    pub spread: f64, // mid price a - mid price b
    // pub spread_pct: f64,
    pub spread_buy :f64, // a ask - b bid
    pub spread_sell :f64, // a bid - b ask
    pub orderbook1: LocalOrderbook,
    pub orderbook2: LocalOrderbook,

}

impl PriceSpreadUnit {
    pub fn new(symbol: String, orderbook1: LocalOrderbook, orderbook2: LocalOrderbook) -> Self {
        let mid_price_a = (orderbook1.get_best_ask().unwrap().0 + orderbook1.get_best_bid().unwrap().0) / 2.0;
        let mid_price_b = (orderbook2.get_best_ask().unwrap().0 + orderbook2.get_best_bid().unwrap().0) / 2.0;
        let timestamp = chrono::Utc::now().timestamp_millis() as u64;
        let spread = mid_price_a - mid_price_b;
        let spread_buy = orderbook1.get_best_ask().unwrap().0 - orderbook2.get_best_bid().unwrap().0;
        let spread_sell = orderbook1.get_best_bid().unwrap().0 - orderbook2.get_best_ask().unwrap().0; 
        // let exchange_a_ask = orderbook1.get_best_ask().unwrap().0;
        // let exchange_a_bid = orderbook1.get_best_bid().unwrap().0;
        // let exchange_b_ask = orderbook2.get_best_ask().unwrap().0;
        // let exchange_b_bid = orderbook2.get_best_bid().unwrap().0;
        Self { symbol, timestamp, mid_price_a, mid_price_b,  spread, spread_buy, spread_sell, orderbook1, orderbook2 }
    }
}

