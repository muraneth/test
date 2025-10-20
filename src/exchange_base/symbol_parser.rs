use crate::exchange_base::symbol_map::get_base_by_map;
use crate::log_info;
pub fn get_base_symbol_and_multiplier(inst_id: &str) -> (&str,u64) {

    let suffixes = ["USDT", "USDC"];

    for suffix in &suffixes {
        if inst_id.ends_with(suffix) {
            let base_len = inst_id.len() - suffix.len();
            if base_len > 0 {
                return  parse_token_symbol_with_multiplier(&inst_id[..base_len]);
            }
        }
    }

    (inst_id,1)
}

pub fn parse_token_symbol_with_multiplier(symbol: &str) -> (&str,u64) {

    let cleaned = symbol.trim();
    
    // Try to find numeric prefix patterns, 顺序从大到小
    let multipliers_to_check = [ 1000000,100000, 10000, 1000,];
    
    for multiplier in multipliers_to_check {
        let multiplier_str = multiplier.to_string();
        if cleaned.starts_with(&multiplier_str) {
            let symbol = &cleaned[multiplier_str.len()..];
            // log_info!("parse_token_symbol_with_multiplier, symbol:{} multiplier:{}",symbol,multiplier);
            
            return (symbol,multiplier);
        }
    }
    
    get_base_by_map(symbol)
}