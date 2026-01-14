use serde::{Serialize, Deserialize};

// The processed market data entry that gets stored in the cache
// Contains the timestamp and calculated spread (best ask - best bid)
#[derive(Debug, Serialize)]
pub struct MarketDataEntry {
   pub time: i64,    
   pub spread: f64,    
}

// Top-level structure for parsing the input JSON file
#[derive(Deserialize)]
pub(crate) struct InputFile {
    #[serde(default)]
    pub market_data_entries: Vec<RawEntry>,
}

// Raw market data entry from JSON with full order book levels
// Each entry has a timestamp and lists of bids/asks
#[derive(Deserialize)]
pub(crate) struct RawEntry {
    pub utc_epoch_ns: Option<i64>,
    #[serde(default)]
    pub bids: Vec<Level>,   
    #[serde(default)]
    pub asks: Vec<Level>, 
}

// A single order book level with price and volume
#[derive(Deserialize)]
pub(crate) struct Level {
    pub price: Option<f64>, 
    pub amount: Option<f64>,  
}