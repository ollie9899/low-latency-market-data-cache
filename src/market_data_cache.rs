use crate::MarketDataEntry;
use crate::TimeBucket;
use crate::cache_error::CacheError;
use crate::ingest_data::extract_spreads;
use core::f64;
use std::io::Error;

// 100ms buckets over 1 hour = 36,000 total buckets
const BUCKET_SIZE_MS: i64 = 100;
const NUM_BUCKETS: i64 = 36000;
const NBINS: usize = 256;
pub const MIN_SPREAD: f64 = 0.0;
pub const MAX_SPREAD: f64 = 100.0;

#[inline]
fn bin_to_spread(bin_idx: usize) -> f64 {
    // Return the center of the bin
    let bin_width = (MAX_SPREAD - MIN_SPREAD) / NBINS as f64;
    MIN_SPREAD + (bin_idx as f64 + 0.5) * bin_width
}

#[inline]
fn validate_start_end_times(start_time: i64, end_time: i64) -> Result<(i64, i64), CacheError> {
    // Check for negative times first, before comparing end to start
    if end_time < 0 || start_time < 0 {
        return Err(CacheError::NegativeTime);
    }

    if end_time < start_time {
        return Err(CacheError::InvalidTimeRange);
    }
    
    // Convert nanoseconds to milliseconds
    Ok((start_time / 1_000_000, end_time / 1_000_000))
}

pub struct MarketDataCache {
    buckets: Box<[TimeBucket; 36000]>,
}

impl MarketDataCache {
    pub fn new() -> MarketDataCache {
        // Box the array to avoid stack overflow - 36,000 buckets is ~37MB
        let buckets: Box<[TimeBucket; 36000]> = (0..36000)
            .map(|i: i64| {
                let start_time = i * BUCKET_SIZE_MS;
                let bucket = TimeBucket::new(start_time);
                bucket
            })
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .unwrap();

        Self { buckets: buckets }
    }

    // Pre-populate with data for testing.
    pub fn with_file(file_path: &str) -> Result<MarketDataCache, Error> {
        match extract_spreads(file_path) {
            Ok(spreads) => {
                let mut market_data_cache = MarketDataCache::new();
                for spread in &spreads {
                    market_data_cache.insert(spread);
                }
                Ok(market_data_cache)
            }
            Err(e) => Err(Error::new(std::io::ErrorKind::Other, e)),
        }
    }

    #[inline]
    fn get_bucket_index(&self, time: i64) -> usize {
        // Modulo ensures we wrap around after filling all buckets (circular buffer)
        ((time / BUCKET_SIZE_MS) % NUM_BUCKETS) as usize
    }

    // Insert an entry into the cache.
    pub fn insert(&mut self, data: &MarketDataEntry) {
        // convert from ns to ms
        let time = data.time / 1_000_000;
        let index = self.get_bucket_index(time);
        let bucket_start_time = (time / BUCKET_SIZE_MS) * BUCKET_SIZE_MS;
        let bucket = &mut self.buckets[index];
        
        // Check if this bucket has been overwritten (circular buffer wrapped around)
        if bucket_start_time != bucket.start_time {
            bucket.reset_bucket(bucket_start_time);
        }
        bucket.insert(data.spread);
    }

    // Remove all entries older or the same age as the specified time.
    // This function is only used for some periodic cleanup.
    // This doesnt raise an error if time < 0 (negative) but I think its fair to just do nothing in this case.
    pub fn remove_up_to(&mut self, time: i64) {
        if time <= 0 {
            return;
        }
        // assume time given in ns
        let time = time / 1_000_000;
        let cutoff_bucket = (time / BUCKET_SIZE_MS) * BUCKET_SIZE_MS;
        let oldest_bucket = cutoff_bucket - ((NUM_BUCKETS as i64 - 1) * BUCKET_SIZE_MS);

        let start_bucket = oldest_bucket / BUCKET_SIZE_MS;
        let end_bucket = cutoff_bucket / BUCKET_SIZE_MS;

        // Only reset buckets that actually match the expected time (haven't been overwritten yet)
        for i in start_bucket..=end_bucket {
            let index = (i % NUM_BUCKETS) as usize;
            let expected_start = i * BUCKET_SIZE_MS;
            if self.buckets[index].start_time == expected_start {
                self.buckets[index].reset_bucket(expected_start);
            }
        }
    }

    // Get the total number of entries in the cache.
    // must iterate through all buckets so O(n).
    // could hold a count value and make O(1) but this is a nice simple solution.
    pub fn count(&self) -> i64 {
        self.buckets.iter().map(|b| b.count as i64).sum()
    }

    // Get the number of entries in the given time range.
    // start_time and end_time may be any time within the last 1 hour.
    pub fn count_range(&self, start_time: i64, end_time: i64) -> Result<i64, CacheError> {
        let (start_time, end_time) = validate_start_end_times(start_time, end_time)?;
        let start_bucket = start_time / BUCKET_SIZE_MS;
        let end_bucket = end_time / BUCKET_SIZE_MS;
        let mut count: i64 = 0;

        for i in start_bucket..=end_bucket {
            let index = (i % NUM_BUCKETS) as usize;
            let bucket = &self.buckets[index];
            // Verify bucket hasn't been overwritten by checking start_time matches
            if bucket.start_time == i * BUCKET_SIZE_MS {
                count += bucket.count as i64;
            }
        }
        Ok(count)
    }

    // Get the 10th, 50th, and 90th percentiles of the spread in the given time range.
    // Spread is defined as the difference between the lowest ask price and highest bid price.
    // start_time and end_time may be any time within the last 1 hour.
    pub fn spread_percentiles(
        &self,
        start_time: i64,
        end_time: i64,
    ) -> Result<(f64, f64, f64), CacheError> {
        let (start_time, end_time) = validate_start_end_times(start_time, end_time)?;

        let start_bucket = start_time / BUCKET_SIZE_MS;
        let end_bucket = end_time / BUCKET_SIZE_MS;

        // Combine histograms from all buckets in the range
        let mut combined_hist = [0u32; 256];
        let mut total_count: u64 = 0;

        for i in start_bucket..=end_bucket {
            let index = (i % NUM_BUCKETS) as usize;
            let bucket = &self.buckets[index];
            if bucket.start_time == i * BUCKET_SIZE_MS {
                for bin_idx in 0..256 {
                    combined_hist[bin_idx] += bucket.hist[bin_idx];
                }
                total_count += bucket.count as u64;
            }
        }
        
        if total_count == 0 {
            return Err(CacheError::NoDataInRange);
        }

        let mut cumulative = 0u64;
        // Use -1.0 as a comparison since spreads can't be negative
        let mut p10 = -1.0;
        let mut p50 = -1.0;
        let mut p90 = -1.0;

        // Calculate positions using ceiling to handle small counts correctly
        let p10_pos = ((total_count as f64 * 0.10).ceil() as u64).max(1);
        let p50_pos = ((total_count as f64 * 0.50).ceil() as u64).max(1);
        let p90_pos = ((total_count as f64 * 0.90).ceil() as u64).max(1);
        
        // Walk through histogram bins to find percentiles
        for bin_idx in 0..256 {
            cumulative += combined_hist[bin_idx] as u64;

            let bin_center = bin_to_spread(bin_idx);

            if p10 < 0.0 && cumulative >= p10_pos {
                p10 = bin_center;
            }
            if p50 < 0.0 && cumulative >= p50_pos {
                p50 = bin_center;
            }
            if p90 < 0.0 && cumulative >= p90_pos {
                p90 = bin_center;
                break; // Found all percentiles
            }
        }

        Ok((p10, p50, p90))
    }

    // Get the minimum spread in the given time range.
    // start_time and end_time may be any time within the last 1 hour.
    pub fn min_spread(&self, start_time: i64, end_time: i64) -> Result<f64, CacheError> {
        let (start_time, end_time) = validate_start_end_times(start_time, end_time)?;
        let start_bucket = start_time / BUCKET_SIZE_MS;
        let end_bucket = end_time / BUCKET_SIZE_MS;
        
        // Start with infinity so any real value will be smaller
        let mut min_spread: f64 = f64::INFINITY;

        for i in start_bucket..=end_bucket {
            let index = (i % NUM_BUCKETS) as usize;
            let bucket = &self.buckets[index];
            
            // Verify bucket hasn't been overwritten and actually has data
            if (bucket.start_time == i * BUCKET_SIZE_MS) && bucket.count > 0 {
                min_spread = min_spread.min(bucket.min_spread);
            }
        }
        
        // If still infinity, we never found any data
        if min_spread == f64::INFINITY {
            return Err(CacheError::NoDataInRange);
        }
        Ok(min_spread)
    }

    
    // Get the maximum spread in the given time range.
    // start_time and end_time may be any time within the last 1 hour.
    pub fn max_spread(&self, start_time: i64, end_time: i64) -> Result<f64, CacheError> {
        let (start_time, end_time) = validate_start_end_times(start_time, end_time)?;
        let start_bucket = start_time / BUCKET_SIZE_MS;
        let end_bucket = end_time / BUCKET_SIZE_MS;
        
        // Start with negative infinity so any real value will be larger
        let mut max_spread: f64 = f64::NEG_INFINITY;

        for i in start_bucket..=end_bucket {
            let index = (i % NUM_BUCKETS) as usize;
            let bucket = &self.buckets[index];
            
            // Verify bucket hasn't been overwritten and actually has data
            if (bucket.start_time == i * BUCKET_SIZE_MS) && bucket.count > 0 {
                max_spread = max_spread.max(bucket.max_spread);
            }
        }
        
        // If still negative infinity, we never found any data
        if max_spread == f64::NEG_INFINITY {
            return Err(CacheError::NoDataInRange);
        }
        Ok(max_spread)
    }
}

#[cfg(test)]

mod tests {
    use super::*;

    #[test]
    fn test_create_from_file() {
        let cache = MarketDataCache::with_file("./market_data.json").unwrap();
        let count = cache.count();
        assert!(count != 0);
    }

    #[test]
    fn test_create_from_invalid_file() {
        let result = MarketDataCache::with_file("./notafile.json");
        assert!(result.is_err());
    }

    #[test]
    fn test_insert() {
        let mut cache = MarketDataCache::new();
        let entry = MarketDataEntry {
            time: 10002342340,
            spread: 5.0,
        };
        cache.insert(&entry);
        assert_eq!(cache.count(), 1);
    }

    #[test]
    fn test_many_same_bucket() {
        let mut cache = MarketDataCache::new();
        for i in 0..50 {
            cache.insert(&MarketDataEntry {
                time: 100_000_000 + (i * 50000),
                spread: (5.0),
            });
        }
        assert_eq!(cache.count(), 50);
    }
    #[test]
    fn test_many_diff_buckets() {
        let mut cache = MarketDataCache::new();
        for i in 0..100 {
            cache.insert(&MarketDataEntry {
                time: i * 100_000_000,
                spread: 5.0,
            });
        }
        assert_eq!(cache.count(), 100);
    }

    #[test]
    fn test_overwrite_of_bucket() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 9.0,
        });
        assert_eq!(cache.count(), 1);
        let hour_later = (NUM_BUCKETS * BUCKET_SIZE_MS + 100) * 1_000_000;
        cache.insert(&MarketDataEntry {
            time: hour_later,
            spread: 8.0,
        });
        assert_eq!(cache.count(), 1);
    }

    #[test]
    fn test_count_range_simple() {
        let mut cache = MarketDataCache::new();

        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 200_000_000,
            spread: 4.0,
        });
        cache.insert(&MarketDataEntry {
            time: 300_000_000,
            spread: 5.0,
        });

        let count = cache.count_range(100_000_000, 200_000_000).unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn count_range_none() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 500_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 500_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 650_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 900_000_000,
            spread: 3.0,
        });

        let count = cache.count_range(1_500_000_000, 1_700_000_000).unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn count_range_values_old() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 500_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 500_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 650_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 900_000_000,
            spread: 3.0,
        });

        let count = cache
            .count_range(
                500_000 + (BUCKET_SIZE_MS * NUM_BUCKETS * 1_000_000),
                1_000_000_000 + (BUCKET_SIZE_MS * NUM_BUCKETS * 1_000_000),
            )
            .unwrap();
        assert_eq!(count, 0);
    }
    #[test]
    fn count_range_some() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 500_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 500_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 650_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 900_000_000,
            spread: 3.0,
        });

        let count = cache.count_range(650_000_000, 900_000_000).unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn test_count_range_invalid_end_before_start() {
        let cache = MarketDataCache::new();
        let result = cache.count_range(500_000_000, 100_000_000);
        assert!(matches!(result, Err(CacheError::InvalidTimeRange)));
    }

    #[test]
    fn test_count_range_negative_time() {
        let cache = MarketDataCache::new();
        let result = cache.count_range(-1, 100_000_000);
        assert!(matches!(result, Err(CacheError::NegativeTime)));
    }
    // min spread tests
    #[test]
    fn test_min_spread_simple() {
        let mut cache = MarketDataCache::new();

        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 5.0,
        });
        cache.insert(&MarketDataEntry {
            time: 200_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 300_000_000,
            spread: 7.0,
        });

        let min = cache.min_spread(0, 400_000_000).unwrap();
        assert_eq!(min, 3.0);
    }

    #[test]
    fn test_min_spread_single_value() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 4.5,
        });

        let min = cache.min_spread(0, 200_000_000).unwrap();
        assert_eq!(min, 4.5);
    }

    #[test]
    fn test_min_spread_empty_range() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 300_000_000,
            spread: 7.0,
        });
        let result = cache.min_spread(0, 100_000_000);
        assert!(matches!(result, Err(CacheError::NoDataInRange)));
    }

    #[test]
    fn test_min_spread_invalid_range() {
        let cache = MarketDataCache::new();
        let result = cache.min_spread(500_000_000, 100_000_000);
        assert!(matches!(result, Err(CacheError::InvalidTimeRange)));
    }
    // max spread tests
    #[test]
    fn test_max_spread_simple() {
        let mut cache = MarketDataCache::new();

        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 5.0,
        });
        cache.insert(&MarketDataEntry {
            time: 200_000_000,
            spread: 3.0,
        });
        cache.insert(&MarketDataEntry {
            time: 300_000_000,
            spread: 7.0,
        });

        let max = cache.max_spread(0, 400_000_000).unwrap();
        assert_eq!(max, 7.0);
    }

    #[test]
    fn test_max_spread_single_value() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 4.5,
        });

        let max = cache.max_spread(0, 200_000_000).unwrap();
        assert_eq!(max, 4.5);
    }

    #[test]
    fn test_max_spread_empty_range() {
        let mut cache = MarketDataCache::new();
        let result = cache.max_spread(0, 100_000_000);
        cache.insert(&MarketDataEntry {
            time: 300_000_000,
            spread: 7.0,
        });
        cache.insert(&MarketDataEntry {
            time: (100_000_000 + (NUM_BUCKETS * BUCKET_SIZE_MS * 1_000_000)),
            spread: 2.0,
        });
        assert!(matches!(result, Err(CacheError::NoDataInRange)));
    }

    #[test]
    fn test_max_spread_invalid_range() {
        let cache = MarketDataCache::new();
        let result = cache.max_spread(500_000_000, 100_000_000);
        assert!(matches!(result, Err(CacheError::InvalidTimeRange)));
    }

    #[test]
    fn test_max_spread_clamped_values() {
        let mut cache = MarketDataCache::new();

        // greater than max
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 150.0,
        });

        let max = cache.max_spread(0, 200_000_000).unwrap();
        assert_eq!(max, 150.0);
    }

    // spread percentile tests

    #[test]
    fn test_spread_percentiles_uniform_distribution() {
        let mut cache = MarketDataCache::new();
        for i in 0..100 {
            cache.insert(&MarketDataEntry {
                time: (i * 1_000_000) as i64,
                spread: 1.0 + (i as f64 / 100.0) * 9.0,
            });
        }

        let (p10, p50, p90) = cache.spread_percentiles(0, 100_000_000).unwrap();
        assert!(p10 > 1.5 && p10 < 2.5, "p10 = {}", p10);
        assert!(p50 > 5.0 && p50 < 6.0, "p50 = {}", p50);
        assert!(p90 > 8.5 && p90 < 9.5, "p90 = {}", p90);
    }

    #[test]
    fn test_spread_percentiles_single_value() {
        let mut cache = MarketDataCache::new();

        for i in 0..10 {
            cache.insert(&MarketDataEntry {
                time: (i * 1_000_000) as i64,
                spread: 5.0,
            });
        }

        let (p10, p50, p90) = cache.spread_percentiles(0, 100_000_000).unwrap();
        assert!((p10 - 5.0).abs() < 0.5, "p10 = {}", p10);
        assert!((p50 - 5.0).abs() < 0.5, "p50 = {}", p50);
        assert!((p90 - 5.0).abs() < 0.5, "p90 = {}", p90);
    }

    #[test]
    fn test_spread_percentiles_two_values() {
        let mut cache = MarketDataCache::new();

        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 2.0,
        });
        cache.insert(&MarketDataEntry {
            time: 200_000_000,
            spread: 8.0,
        });

        let (p10, _, p90) = cache.spread_percentiles(0, 300_000_000).unwrap();

        assert!(p10 < 4.0, "p10 = {}", p10);
        assert!(p90 > 6.0, "p90 = {}", p90);
    }

    #[test]
    fn test_spread_percentiles_empty_range() {
        let cache = MarketDataCache::new();
        let result = cache.spread_percentiles(0, 100_000_000);
        assert!(matches!(result, Err(CacheError::NoDataInRange)));
    }

    #[test]
    fn test_spread_percentiles_no_data_in_range() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry {
            time: 100_000_000,
            spread: 5.0,
        });

        let result = cache.spread_percentiles(500_000_000, 600_000_000);
        assert!(matches!(result, Err(CacheError::NoDataInRange)));
    }

    #[test]
    fn test_spread_percentiles_invalid_range() {
        let cache = MarketDataCache::new();
        let result = cache.spread_percentiles(500_000_000, 100_000_000);
        assert!(matches!(result, Err(CacheError::InvalidTimeRange)));
    }

    #[test]
    fn test_spread_percentiles_skewed_distribution() {
        let mut cache = MarketDataCache::new();

        for i in 0..89 {
            cache.insert(&MarketDataEntry {
                time: (i * 1_000_000) as i64,
                spread: 3.0,
            });
        }
        for i in 89..100 {
            cache.insert(&MarketDataEntry {
                time: (i * 1_000_000) as i64,
                spread: 20.0,
            });
        }

        let (p10, p50, p90) = cache.spread_percentiles(0, 100_000_000).unwrap();

        assert!(p10 < 5.0, "p10 = {}", p10);
        assert!(p50 < 5.0, "p50 = {}", p50);
        assert!(p90 > 15.0, "p90 = {}", p90);
    }

    #[test]
    fn test_bin_to_spread_boundaries() {
        let bin_width = (MAX_SPREAD - MIN_SPREAD) / NBINS as f64;

        assert_eq!(bin_to_spread(0), MIN_SPREAD + 0.5 * bin_width);

        assert_eq!(bin_to_spread(255), MIN_SPREAD + 255.5 * bin_width);

        assert!(bin_to_spread(255) < MAX_SPREAD);
    }

    #[test]
    fn test_bin_to_spread_midpoint() {
        let mid = bin_to_spread(128);
        assert!(mid > 49.0 && mid < 51.0, "mid = {}", mid);
    }


    #[test]
    fn test_validate_times_valid() {
        let result = validate_start_end_times(100_000_000, 200_000_000);
        assert!(result.is_ok());
        let (start, end) = result.unwrap();
        assert_eq!(start, 100);
        assert_eq!(end, 200);
    }

    #[test]
    fn test_validate_times_end_before_start() {
        let result = validate_start_end_times(200_000_000, 100_000_000);
        assert!(matches!(result, Err(CacheError::InvalidTimeRange)));
    }

    #[test]
    fn test_validate_times_negative_start() {
        let result = validate_start_end_times(-1, 100_000_000);
        assert!(matches!(result, Err(CacheError::NegativeTime)));
    }

    #[test]
    fn test_validate_times_negative_end() {
        let result = validate_start_end_times(0, -1);
        assert!(matches!(result, Err(CacheError::NegativeTime)));
    }

    #[test]
    fn test_validate_times_both_zero() {
        let result = validate_start_end_times(0, 0);
        assert!(result.is_ok());
        let (start, end) = result.unwrap();
        assert_eq!(start, 0);
        assert_eq!(end, 0);
    }

    #[test]
    fn test_large_number_of_inserts() {
        let mut cache = MarketDataCache::new();
        
        for i in 0..10000 {
            cache.insert(&MarketDataEntry {
                time: (i * 10_000) as i64,
                spread: 3.0 + (i % 100) as f64 * 0.01,
            });
        }
        
        assert_eq!(cache.count(), 10000);
        
        let (p10, p50, p90) = cache.spread_percentiles(0, 100_000_000).unwrap();
        assert!(!p10.is_nan());
        assert!(!p50.is_nan());
        assert!(!p90.is_nan());
    }

     #[test]
    fn test_full_hour() {
        let mut cache = MarketDataCache::new();
        
        for i in 0i64..36000 {
            cache.insert(&MarketDataEntry {
                time: (i * 100_000_000) as i64,
                spread: 5.0,
            });
        }
        
        assert_eq!(cache.count(), 36000);
        
        let min = cache.min_spread(0, 3_600_000_000_000).unwrap();
        let max = cache.max_spread(0, 3_600_000_000_000).unwrap();
        assert_eq!(min, 5.0);
        assert_eq!(max, 5.0);
    }

     #[test]
    fn test_edge_case_zero_spread() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry { time: 100_000_000, spread: 0.0 });
        
        let min = cache.min_spread(0, 200_000_000).unwrap();
        let max = cache.max_spread(0, 200_000_000).unwrap();
        
        assert_eq!(min, 0.0);
        assert_eq!(max, 0.0);
    }

    #[test]
    fn test_edge_case_max_spread() {
        let mut cache = MarketDataCache::new();
        cache.insert(&MarketDataEntry { time: 100_000_000, spread: MAX_SPREAD });
        
        let max = cache.max_spread(0, 200_000_000).unwrap();
        assert_eq!(max, MAX_SPREAD);
    }

       #[test]
    fn test_large_same_bucket() {
        let mut cache = MarketDataCache::new();
        
        for i in 0..10000 {
            cache.insert(&MarketDataEntry {
                time: 100_000_000 + i * 1_000, 
                spread: 5.0 + i as f64 * 0.1,
            });
        }

        assert_eq!(cache.count(), 10000);
        
        let min = cache.min_spread(100_000_000, 150_000_000).unwrap();
        let max = cache.max_spread(100_000_000, 150_000_000).unwrap();
        
        assert_eq!(min, 5.0);  
        assert!((max - 1004.9).abs() < 0.01);
    }
}