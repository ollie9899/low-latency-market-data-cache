// Histogram configuration for percentile calculation
const NBINS: usize = 256;

// clamp to a spread of a 100 assuming normal market conditions.
// This could be too low and bias high end percentiles in times of high volatility
pub const MIN_SPREAD: f64 = 0.0;
pub const MAX_SPREAD: f64 = 100.0;

// Convert a spread value to a histogram bin index
// Spreads outside the 0-100 range get clamped
#[inline]
fn spread_to_bin(spread: f64) -> usize {
    let clamped_spread = spread.clamp(MIN_SPREAD, MAX_SPREAD);
    
    // Normalize to 0.0-1.0 range
    let t = (clamped_spread - MIN_SPREAD) / (MAX_SPREAD - MIN_SPREAD);
    
    // Map to bin index (0-255)
    let mut index = (t * NBINS as f64) as usize;
    
    // Safety check - shouldn't happen with clamping but prevents out of bounds
    if index >= NBINS {
        index = NBINS - 1;
    }
    index
}

// A single time bucket (100ms window) containing aggregated spread data
// Stores both exact min/max values and a histogram for approximate percentiles
#[derive(Clone, Debug)]
pub struct TimeBucket {
    // Histogram bins for percentile calculation
    pub hist: [u32; NBINS],
    // Exact minimum spread (full precision)        
    pub min_spread: f64, 
    // Exact maximum spread (full precision)           
    pub max_spread: f64,   
    // Total number of entries in this bucket         
    pub count: u32,
    // Bucket start time in milliseconds                
    pub start_time: i64,            
}

impl TimeBucket {
    pub fn new(start_time: i64) -> Self {
        TimeBucket {
            hist: [0u32; NBINS],
            // Will be replaced on first insert
            min_spread: f64::INFINITY,
            // Will be replaced on first insert     
            max_spread: f64::NEG_INFINITY, 
            start_time: start_time,
            count: 0,
        }
    }
    
    // Add a spread value to this bucket
    // Updates both exact min/max and increments the appropriate histogram bin
    pub fn insert(&mut self, spread: f64) {
        // Track exact extremes
        self.min_spread = self.min_spread.min(spread);
        self.max_spread = self.max_spread.max(spread);
        self.count += 1;
        
        // Add to histogram for percentile calculations
        let hist_index = spread_to_bin(spread);
        self.hist[hist_index] += 1;
    }
    
    // Reset bucket for reuse when circular buffer wraps around
    // Called when an old bucket gets overwritten with new time window data
    pub fn reset_bucket(&mut self, start_time: i64) {
        self.hist.fill(0);
        self.min_spread = f64::INFINITY;
        self.max_spread = f64::NEG_INFINITY;
        self.start_time = start_time;
        self.count = 0;
    }
}