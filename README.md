# Market Data Cache

## Overview

This low latency cache stores 1 hour of market data with 100ms granularity using a fixed-size circular buffer. It provides ultra-fast percentile queries through pre-computed histograms.

**Circular Buffer**  
The specification required querying data within the last hour, meaning older data can be discarded. A circular buffer naturally overwrites obsolete data without manual cleanup—perfect for this use case. Fixed size array is Contiguous memory(faster than hash), and because it naturally overwrites it doesn't require a flush every  x amount of time to reduce the size which would come with a performance cost.


**100ms Buckets**  
The specification dictated 100ms granularity. While this can be adjusted, 100ms provides a good balance between precision and memory efficiency for high-frequency market data. 

**Histogram Percentiles (±0.20 precision)**  
Percentiles have ~0.39 bin width (256 bins over 0-100 range), giving ±0.20 maximum error. This precision tradeoff was made for significantly faster queries as hinted at in the specification. Pre-computed histograms enable O(1) percentile calculations instead of O(n log n) sorting.

**100.0 Spread Maximum** 
I chose a spread max of 100 as it seemed sensible given the sample data. Furthermore in a real life sinerio on an asset like the sample data a spread of more than 100 indicates high volitilty/market stress and would require proceding with caution! If this were to happen my implementation could easily altered for unusual market conditions.

### Core Capabilities

- O(1) Insert - Constant-time data ingestion
- Fixed Memory - Predictable 37MB allocation, never grows
- Fast Percentiles - Sub-millisecond queries via histograms
- Exact Min/Max - Full precision for extreme values
- Auto-Expiry - Old data naturally overwritten after 1 hour
- Real-Time Safe - No allocations in hot path

### Assumptions

Assumed all queries were in nanosecond and that data is given like in the example where the specification states we want lowest ask - highest bid.

### Creation
```rust
// Create empty cache
let cache = MarketDataCache::new();

// Load from file
let cache = MarketDataCache::with_file("./market_data.json")?;
```

### Insert Data
```rust
cache.insert(&MarketDataEntry {
    time: timestamp_ns,  // i64 nanoseconds
    spread: 2.0,         // f64
});
```

### Query Operations
```rust
// Count entries in time range
let count = cache.count_range(start_ns, end_ns)?;

// Get minimum spread
let min = cache.min_spread(start_ns, end_ns)?;

// Get maximum spread
let max = cache.max_spread(start_ns, end_ns)?;

// Get percentiles (p10, p50, p90)
let (p10, p50, p90) = cache.spread_percentiles(start_ns, end_ns)?;