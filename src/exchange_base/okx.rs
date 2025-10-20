
use crate::exchange_base::symbol_map::get_base_by_map;
pub fn get_base_symbol(symbol: &str) -> String {
    // BTC-USDT-SWAP -> BTC

    let parts: Vec<&str> = symbol.split('-').collect();
    parts[0].to_string()
    // get_base_by_map( parts[0])

}