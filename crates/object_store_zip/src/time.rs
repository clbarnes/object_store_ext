//! Conversions between `jiff` (used in our public API) and `chrono`
//! (used by `object_store` and `rc-zip`).
//!
//! Isolated here so that chrono can be dropped easily once our dependencies stop using it.

use chrono::{DateTime, Utc};
use jiff::Timestamp;

const NANOS_PER_SEC: i32 = 1_000_000_000;

/// Convert a chrono UTC datetime into a jiff timestamp.
///
/// Saturates at jiff's supported range, which is narrower than chrono's
/// (roughly years -9999 to 9999).
pub(crate) fn to_jiff(dt: DateTime<Utc>) -> Timestamp {
    let secs = dt.timestamp();
    // always in 0..1e9 (leap seconds aside, which we clamp)
    let nanos = dt.timestamp_subsec_nanos().min(NANOS_PER_SEC as u32 - 1) as i32;
    match Timestamp::new(secs, nanos) {
        Ok(ts) => ts,
        Err(_) if secs < 0 => Timestamp::MIN,
        Err(_) => Timestamp::MAX,
    }
}

/// Convert a jiff timestamp into a chrono UTC datetime.
///
/// Lossless: chrono's range is a superset of jiff's.
pub(crate) fn to_chrono(ts: Timestamp) -> DateTime<Utc> {
    let mut secs = ts.as_second();
    // jiff's sub-second part has the same sign as the seconds; chrono's is always positive.
    let mut nanos = ts.subsec_nanosecond();
    if nanos < 0 {
        secs -= 1;
        nanos += NANOS_PER_SEC;
    }
    DateTime::from_timestamp(secs, nanos as u32).expect("jiff range is within chrono range")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        for ts in [
            Timestamp::UNIX_EPOCH,
            Timestamp::new(1_700_000_000, 123_456_789).unwrap(),
            Timestamp::new(-1, -500_000_000).unwrap(),
            Timestamp::new(-1_000_000, -1).unwrap(),
            Timestamp::MIN,
            Timestamp::MAX,
        ] {
            assert_eq!(to_jiff(to_chrono(ts)), ts, "{ts}");
        }
    }

    #[test]
    fn negative_subsec() {
        let ts = Timestamp::new(-1, -500_000_000).unwrap();
        let dt = to_chrono(ts);
        assert_eq!(dt.timestamp(), -2);
        assert_eq!(dt.timestamp_subsec_nanos(), 500_000_000);
    }
}
