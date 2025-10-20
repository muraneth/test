use crate::types::orderbook::LocalOrderbook;
use std::fmt;

/// Display trait for traditional orderbook view
pub trait OrderbookDisplay {
    fn display_traditional(&self, depth: usize) -> String;
    fn display_compact(&self) -> String;
}

impl OrderbookDisplay for LocalOrderbook {
    /// Display orderbook in traditional format
    /// Asks on top (ascending), Bids on bottom (descending)
    fn display_traditional(&self, depth: usize) -> String {
        let mut output = String::new();
        
        // Header
        output.push_str(&format!("\n┌─────────────────────────────────────────────┐\n"));
        output.push_str(&format!("│  {} - {}  \n", self.exchange_type, self.symbol));
        output.push_str(&format!("├─────────────────────────────────────────────┤\n"));
        
        // Asks (reversed to show lowest at bottom)
        output.push_str("│  ASKS (Sell Orders)                         │\n");
        output.push_str("├──────────────────┬──────────────────────────┤\n");
        output.push_str("│      Price       │         Size             │\n");
        output.push_str("├──────────────────┼──────────────────────────┤\n");
        
        let ask_count = self.asks.len().min(depth);
        // Display asks in reverse (highest to lowest, so lowest is at bottom)
        for i in (0..ask_count).rev() {
            let ask = &self.asks[i];
            output.push_str(&format!("│ {:>16.2} │ {:>24.8} │\n", 
                ask.price, ask.amount));
        }
        
        // Spread line
        if let (Some((bid_px, _)), Some((ask_px, _))) = (self.get_best_bid(), self.get_best_ask()) {
            let spread = ask_px - bid_px;
            let spread_bps = (spread / ask_px) * 10000.0;
            output.push_str("├──────────────────┴──────────────────────────┤\n");
            output.push_str(&format!("│  Spread: ${:.2} ({:.2} bps){:>13}│\n", 
                spread, spread_bps, ""));
            output.push_str("├──────────────────┬──────────────────────────┤\n");
        } else {
            output.push_str("├──────────────────┼──────────────────────────┤\n");
        }
        
        // Bids (highest to lowest)
        let bid_count = self.bids.len().min(depth);
        for i in 0..bid_count {
            let bid = &self.bids[i];
            output.push_str(&format!("│ {:>16.2} │ {:>24.8} │\n", 
                bid.price, bid.amount));
        }
        
        output.push_str("├──────────────────┴──────────────────────────┤\n");
        output.push_str("│  BIDS (Buy Orders)                          │\n");
        output.push_str("└─────────────────────────────────────────────┘\n");
        
        output
    }
    
    /// Display compact orderbook (one line)
    fn display_compact(&self) -> String {
        if let (Some((bid_px, bid_sz)), Some((ask_px, ask_sz))) = 
            (self.get_best_bid(), self.get_best_ask()) {
            let mid = (bid_px + ask_px) / 2.0;
            let spread = ask_px - bid_px;
            let spread_bps = (spread / mid) * 10000.0;
            
            format!("[{}] {} | Bid: {:.4}@{:.2} | Mid: {:.2} | Ask: {:.4}@{:.2} | Spread: {:.2}bps",
                self.exchange_type,
                self.symbol,
                bid_sz,
                bid_px,
                mid,
                ask_sz,
                ask_px,
                spread_bps
            )
        } else {
            format!("[{}] {} | No valid orderbook", self.exchange_type, self.symbol)
        }
    }
}

impl fmt::Display for LocalOrderbook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.display_traditional(10))
    }
}

