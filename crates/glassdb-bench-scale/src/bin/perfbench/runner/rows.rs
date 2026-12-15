//! The rows of a growing pool, and the counters that number them.
//!
//! Each row belongs to one key of the counter pool, for example an order line
//! to its district. The value of a counter key ends with the next sequence
//! number of its rows. A read-modify-write changes only the first byte of the
//! value, so it keeps the counter, but a write without a read replaces it.

use glassdb::Error as GError;

/// The bytes of a counter at the end of the value of a counter key.
pub(crate) const COUNTER_BYTES: usize = 8;

/// Returns the key of row `row` of sequence number `seq` of the counter key
/// `counter`. The keys of one counter key sort by sequence number, then by
/// row.
pub(crate) fn row_key(counter: &[u8], seq: u64, row: u16) -> Vec<u8> {
    let mut key = prefix(counter);
    key.extend_from_slice(&seq.to_be_bytes());
    key.extend_from_slice(&row.to_be_bytes());
    key
}

/// Returns the prefix of the rows of the counter key `counter`.
pub(crate) fn prefix(counter: &[u8]) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(counter.len() + 1 + 8 + 2);
    prefix.extend_from_slice(counter);
    prefix.push(b'/');
    prefix
}

/// Returns the sequence number of `key`, a row of the counter key `counter`.
pub(crate) fn seq(key: &[u8], counter: &[u8]) -> Result<u64, GError> {
    key.strip_prefix(prefix(counter).as_slice())
        .and_then(|rest| rest.get(..8))
        .map(|bytes| u64::from_be_bytes(bytes.try_into().expect("8 bytes")))
        .ok_or_else(|| GError::internal("a row key without a sequence number"))
}

/// Returns the counter at the end of `value`.
pub(crate) fn counter(value: &[u8]) -> Result<u64, GError> {
    value
        .len()
        .checked_sub(COUNTER_BYTES)
        .map(|start| u64::from_be_bytes(value[start..].try_into().expect("8 bytes")))
        .ok_or_else(|| GError::internal("a counter value is too short"))
}

/// Returns `value` with the counter `next` at its end.
pub(crate) fn with_counter(mut value: Vec<u8>, next: u64) -> Vec<u8> {
    let start = value.len() - COUNTER_BYTES;
    value[start..].copy_from_slice(&next.to_be_bytes());
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_sort_by_sequence_number_then_row_within_their_counter_key() {
        let keys = [
            row_key(b"07", 9, 3),
            row_key(b"07", 10, 0),
            row_key(b"07", 10, 1),
            row_key(b"07", 256, 0),
        ];
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(keys.iter().all(|key| key.starts_with(&prefix(b"07"))));
        assert!(!row_key(b"08", 0, 0).starts_with(&prefix(b"07")));
        assert_eq!(seq(&keys[3], b"07").unwrap(), 256);
    }

    #[test]
    fn a_counter_keeps_the_start_of_its_value() {
        let value = with_counter(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 42);
        assert_eq!(&value[..2], &[1, 2]);
        assert_eq!(counter(&value).unwrap(), 42);
        assert!(counter(&[1, 2]).is_err());
    }
}
