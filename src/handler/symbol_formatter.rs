
use crate::types::exchange::ExchangeType;

/// Format symbols according to each exchange's requirements
pub fn format_symbols_for_exchange(
    base_symbols: &[String],
    exchange: ExchangeType,
) -> Vec<String> {
    base_symbols
        .iter()
        .map(|symbol| format_symbol_for_exchange(symbol, exchange))
        .collect()
}

/// Format a single symbol for a specific exchange
pub fn format_symbol_for_exchange(base_symbol: &str, exchange: ExchangeType) -> String {
    // If already formatted (contains separator), return as-is
    match exchange {
        ExchangeType::Bybit => {
            // Bybit: BTCUSDT (no separator, uppercase)
            if base_symbol.contains("-") || base_symbol.contains("/") {
                // Already formatted or different format, clean it
                base_symbol.replace("-", "").replace("/", "").to_uppercase()
            } else if base_symbol.ends_with("USDT") || base_symbol.ends_with("USDC") {
                // Already in Bybit format
                base_symbol.to_uppercase()
            } else {
                // Assume it's just the base currency (e.g., "BTC")
                format!("{}USDT", base_symbol.to_uppercase())
            }
        }
        ExchangeType::OKX => {
            // OKX: BTC-USDT-SWAP (with dashes, SWAP suffix)
            if base_symbol.ends_with("-SWAP") {
                // Already formatted
                base_symbol.to_uppercase()
            } else if base_symbol.contains("-") {
                // Has separator but no SWAP
                format!("{}-SWAP", base_symbol.to_uppercase())
            } else if base_symbol.ends_with("USDT") {
                // BTCUSDT -> BTC-USDT-SWAP
                let base = base_symbol.trim_end_matches("USDT");
                format!("{}-USDT-SWAP", base.to_uppercase())
            } else {
                // Just base currency
                format!("{}-USDT-SWAP", base_symbol.to_uppercase())
            }
        }
        ExchangeType::Bitget => {
            // Bitget: BTCUSDT (similar to Bybit)
            if base_symbol.contains("-") || base_symbol.contains("/") {
                base_symbol.replace("-", "").replace("/", "").to_uppercase()
            } else if base_symbol.ends_with("USDT") {
                base_symbol.to_uppercase()
            } else {
                format!("{}USDT", base_symbol.to_uppercase())
            }
        }
        ExchangeType::Binance => {
            // Binance: BTCUSDT (similar to Bybit)
            if base_symbol.ends_with("USDT") {
                base_symbol.to_uppercase()
            } else {
                format!("{}USDT", base_symbol.to_uppercase())
            }
        }
        ExchangeType::Hyperliquid => {
            // Hyperliquid: Just the coin name (e.g., "BTC", "ETH")
            if base_symbol.ends_with("USDT") || base_symbol.ends_with("USD") {
                // Strip quote currency
                base_symbol
                    .trim_end_matches("USDT")
                    .trim_end_matches("USD")
                    .to_uppercase()
            } else {
                base_symbol.to_uppercase()
            }
        }
        ExchangeType::Lighter => {
            // Lighter: Market index as string (e.g., "0", "1", "2")
            // If symbol is numeric, use as-is, otherwise return as uppercase for lookup
            base_symbol.to_uppercase()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bybit_formatting() {
        assert_eq!(format_symbol_for_exchange("BTC", ExchangeType::Bybit), "BTCUSDT");
        assert_eq!(format_symbol_for_exchange("BTCUSDT", ExchangeType::Bybit), "BTCUSDT");
        assert_eq!(format_symbol_for_exchange("BTC-USDT", ExchangeType::Bybit), "BTCUSDT");
    }

    #[test]
    fn test_okx_formatting() {
        assert_eq!(format_symbol_for_exchange("BTC", ExchangeType::OKX), "BTC-USDT-SWAP");
        assert_eq!(format_symbol_for_exchange("BTCUSDT", ExchangeType::OKX), "BTC-USDT-SWAP");
        assert_eq!(format_symbol_for_exchange("BTC-USDT", ExchangeType::OKX), "BTC-USDT-SWAP");
        assert_eq!(format_symbol_for_exchange("BTC-USDT-SWAP", ExchangeType::OKX), "BTC-USDT-SWAP");
    }

    #[test]
    fn test_bitget_formatting() {
        assert_eq!(format_symbol_for_exchange("BTC", ExchangeType::Bitget), "BTCUSDT");
        assert_eq!(format_symbol_for_exchange("BTCUSDT", ExchangeType::Bitget), "BTCUSDT");
    }
}

