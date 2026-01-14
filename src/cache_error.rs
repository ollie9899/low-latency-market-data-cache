// custom errors for queries
#[derive(Debug)]
pub enum CacheError {
    InvalidTimeRange,
    NegativeTime,
    NoDataInRange,
}

impl std::fmt::Display for CacheError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            CacheError::InvalidTimeRange => write!(f, "End time must be greater than start time"),
            CacheError::NegativeTime => write!(f, "Time values cannot be negtive"),
            CacheError::NoDataInRange => write!(f, "No data available in time range"),
        }
    }
}

impl std::error::Error for CacheError {}