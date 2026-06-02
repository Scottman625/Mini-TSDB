//! Timestamp Delta Encoding
//!
//! 原始：[1704067200, 1704067260, 1704067320, ...]
//! 編碼：[1704067200, 60, 60, 60, ...]  ← delta 大幅降低 entropy
//!
//! 壓縮率估算：
//!   原始 i64：8 bytes/value
//!   Delta + varint：1~2 bytes/value（對規律時序）
//!   壓縮率：4x ~ 8x

use crate::types::{Error, Timestamp};

/// 編碼 timestamp 序列
/// 格式：[first_ts: i64 LE][delta_1: zigzag-varint][delta_2: zigzag-varint]...
pub fn encode_timestamps(timestamps: &[Timestamp]) -> Vec<u8> {
    if timestamps.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(timestamps.len() * 3);
    // 第一個 timestamp 完整儲存（8 bytes LE）
    out.extend_from_slice(&timestamps[0].to_le_bytes());
    // 後續 delta zigzag-varint 編碼
    for i in 1..timestamps.len() {
        let delta = timestamps[i] - timestamps[i - 1];
        write_zigzag_varint(delta, &mut out);
    }
    out
}

/// 解碼 timestamp 序列
pub fn decode_timestamps(encoded: &[u8], count: usize) -> Result<Vec<Timestamp>, Error> {
    if count == 0 {
        return Ok(Vec::new());
    }
    if encoded.len() < 8 {
        return Err(Error::Corruption(format!(
            "Delta-encoded timestamp data too short: {} bytes",
            encoded.len()
        )));
    }
    let mut result = Vec::with_capacity(count);
    let first_ts = i64::from_le_bytes(encoded[..8].try_into().unwrap());
    result.push(first_ts);

    let mut pos = 8usize;
    let mut prev = first_ts;
    while result.len() < count {
        let (delta, consumed) = read_zigzag_varint(&encoded[pos..]).map_err(|e| {
            Error::Corruption(format!("Failed to read varint at pos {}: {}", pos, e))
        })?;
        pos += consumed;
        let ts = prev + delta;
        result.push(ts);
        prev = ts;
    }
    Ok(result)
}

// ─── Zigzag varint helpers ────────────────────────────────────────────────────

fn write_zigzag_varint(value: i64, out: &mut Vec<u8>) {
    // Zigzag: -n → 2n-1, n → 2n
    let zigzag = ((value << 1) ^ (value >> 63)) as u64;
    write_varint(zigzag, out);
}

fn write_varint(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80; // continuation bit
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn read_zigzag_varint(data: &[u8]) -> Result<(i64, usize), &'static str> {
    let (zigzag, n) = read_varint(data)?;
    // Undo zigzag
    let value = ((zigzag >> 1) as i64) ^ (-((zigzag & 1) as i64));
    Ok((value, n))
}

fn read_varint(data: &[u8]) -> Result<(u64, usize), &'static str> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for (i, &byte) in data.iter().enumerate() {
        if shift >= 64 {
            return Err("varint overflow");
        }
        value |= ((byte & 0x7F) as u64) << shift;
        shift += 7;
        if byte & 0x80 == 0 {
            return Ok((value, i + 1));
        }
    }
    Err("varint truncated")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode_regular() {
        // 1 分鐘 bar：每隔 60 秒
        let base: i64 = 1_704_067_200_000_000_000; // 2024-01-01 00:00:00 UTC in ns
        let ts: Vec<Timestamp> = (0..100).map(|i| base + i * 60_000_000_000).collect();
        let encoded = encode_timestamps(&ts);
        // 規律 delta = 60s，壓縮應該很好
        let decoded = decode_timestamps(&encoded, ts.len()).unwrap();
        assert_eq!(ts, decoded);
    }

    #[test]
    fn test_encode_decode_single() {
        let ts = vec![1_704_067_200_i64];
        let encoded = encode_timestamps(&ts);
        let decoded = decode_timestamps(&encoded, 1).unwrap();
        assert_eq!(ts, decoded);
    }

    #[test]
    fn test_encode_decode_irregular() {
        let ts: Vec<Timestamp> = vec![100, 150, 200, 350, 400, 1000, 1001];
        let encoded = encode_timestamps(&ts);
        let decoded = decode_timestamps(&encoded, ts.len()).unwrap();
        assert_eq!(ts, decoded);
    }

    #[test]
    fn test_compression_ratio() {
        let base: i64 = 1_704_067_200_000_000_000;
        let ts: Vec<Timestamp> = (0..1000).map(|i| base + i * 60_000_000_000).collect();
        let raw_size  = ts.len() * 8;
        let enc_size  = encode_timestamps(&ts).len();
        // Nanosecond delta = 60_000_000_000 需約 6 varint bytes，比原始 8 bytes 仍有節省
        // 搭配 RLE 可達 4~8x（文檔中的數字）
        println!(
            "Delta encode 1000 ts: raw={} bytes, enc={} bytes, ratio={:.2}x",
            raw_size, enc_size, raw_size as f64 / enc_size as f64
        );
        assert!(
            enc_size < raw_size,
            "Expected enc_size ({}) < raw_size ({})",
            enc_size, raw_size
        );
    }

    #[test]
    fn test_compression_ratio_seconds() {
        // 如果改用 Unix seconds（非 nanoseconds），delta=60，壓縮率顯著提升
        let base: i64 = 1_704_067_200;
        let ts: Vec<Timestamp> = (0..1000).map(|i| base + i * 60).collect();
        let raw_size  = ts.len() * 8;
        let enc_size  = encode_timestamps(&ts).len();
        // delta=60，zigzag=120，需 2 varint bytes，壓縮 4x
        assert!(
            enc_size < raw_size / 3,
            "Expected enc_size ({}) < raw_size/3 ({})",
            enc_size, raw_size / 3
        );
    }
}
