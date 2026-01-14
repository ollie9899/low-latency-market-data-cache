use std::{fs::File, io::BufReader};

use crate::market_data_entry::{InputFile, Level, MarketDataEntry};

// Find the highest bid price that has non-zero volume
// Bids are buy orders - we want the best (highest) price someone will pay
fn best_bid(bids: &[Level]) -> Option<f64> {
    bids.iter()
        .filter(|l| l.amount.unwrap_or(0.0) > 0.0) 
        .filter_map(|l| l.price)
        .max_by(|a, b| a.partial_cmp(b).unwrap())
}

// Find the lowest ask price that has non-zero volume
// Asks are sell orders - we want the best (lowest) price someone will sell at
fn best_ask(asks: &[Level]) -> Option<f64> {
    asks.iter()
        .filter(|l| l.amount.unwrap_or(0.0) > 0.0)  
        .filter_map(|l| l.price)
        .min_by(|a, b| a.partial_cmp(b).unwrap())
}

// Parse JSON file and extract spread data from order book entries
// Spread = best ask - best bid (difference between buy and sell price)
pub fn extract_spreads(path: &str) -> Result<Vec<MarketDataEntry>, String> {
    let file = File::open(path).map_err(|e| e.to_string())?;
    let reader = BufReader::new(file);

    let input: InputFile = serde_json::from_reader(reader).map_err(|e| e.to_string())?;

    let mut out_vec = Vec::with_capacity(input.market_data_entries.len());
    for e in input.market_data_entries {
        // Skip entries with missing or negative timestamps
        let time = match e.utc_epoch_ns {
            Some(t) if t >= 0 => t,
            _ => continue,
        };

        // Need both a valid bid and ask to calculate spread
        let bid = match best_bid(&e.bids) {
            Some(b) => b,
            None => continue,
        };
        let ask = match best_ask(&e.asks) {
            Some(a) => a,
            None => continue,
        };

        let spread = ask - bid;
        
        // Skip invalid negative spread
        if spread.is_sign_negative() {
            continue;
        }
        
        out_vec.push(MarketDataEntry { time, spread });
    }

    Ok(out_vec)
}