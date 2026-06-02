//! Run-Length Encoding（可選壓縮層）
//!
//! 對規律時序（如每分鐘 bar）的 delta 序列特別有效：
//!   [60, 60, 60, ..., 60]  → [(60, 1440)]  (一天的分鐘 bar)

use crate::types::Error;

/// RLE 編碼：輸入任意 i64 序列，輸出 (value, count) 對
pub fn encode_rle(values: &[i64]) -> Vec<u8> {
    if values.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut i = 0;
    while i < values.len() {
        let val = values[i];
        let mut run = 1u32;
        while i + (run as usize) < values.len() && values[i + (run as usize)] == val && run < u32::MAX {
            run += 1;
        }
        // 寫入 value (i64 LE) + count (u32 LE)
        out.extend_from_slice(&val.to_le_bytes());
        out.extend_from_slice(&run.to_le_bytes());
        i += run as usize;
    }
    out
}

/// RLE 解碼，回傳原始 i64 序列
pub fn decode_rle(data: &[u8]) -> Result<Vec<i64>, Error> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if data.len() % 12 != 0 {
        return Err(Error::Corruption(format!(
            "RLE data length {} is not a multiple of 12",
            data.len()
        )));
    }
    let pairs = data.len() / 12;
    let mut result = Vec::new();
    for i in 0..pairs {
        let base = i * 12;
        let val  = i64::from_le_bytes(data[base..base + 8].try_into().unwrap());
        let cnt  = u32::from_le_bytes(data[base + 8..base + 12].try_into().unwrap());
        for _ in 0..cnt {
            result.push(val);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rle_regular() {
        let deltas = vec![60i64; 1440]; // 一天分鐘 bar 的 delta
        let enc = encode_rle(&deltas);
        assert_eq!(enc.len(), 12); // 只需 1 個 (value, count) 對
        let dec = decode_rle(&enc).unwrap();
        assert_eq!(deltas, dec);
    }

    #[test]
    fn test_rle_mixed() {
        let values = vec![60i64, 60, 120, 60, 60, 60];
        let enc = encode_rle(&values);
        let dec = decode_rle(&enc).unwrap();
        assert_eq!(values, dec);
    }
}
