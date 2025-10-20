use std::collections::HashMap;

// Define a constant map with arrays as keys and symbols as values
const SYMBOL_MAP: &[(&[&str], (&str, u64))] = &[
    (&["SHIB1000USDT","SHIB1000"], ("SHIB", 1000u64)),
    (&["EUR", "EURO", "euro"], ("EUR", 1u64)),
];

lazy_static::lazy_static! {
    static ref SYMBOL_HASHMAP: HashMap<&'static str, (&'static str, u64)> = {
        let mut map = HashMap::new();
        for (symbols, (base_symbol, multiplier)) in SYMBOL_MAP {
            for &symbol in *symbols {
                map.insert(symbol, (*base_symbol, *multiplier));
            }
        }
        map
    };
}

pub fn get_base_by_map(symbol: &str) -> (&str, u64) {
    SYMBOL_HASHMAP.get(symbol)
        .copied()
        .unwrap_or((symbol, 1))
}