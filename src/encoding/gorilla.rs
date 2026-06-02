//! Facebook Gorilla XOR Float Compression
//!
//! 核心思想：相鄰 float 的 XOR 結果前導零很多
//!
//! 原始 close prices：185.20, 185.35, 185.28, ...
//! XOR 後：大多數 bit 為 0，只有低位有變化
//! → 只儲存有效 bit 範圍，大幅壓縮
//!
//! 壓縮率估算（金融資料）：
//!   原始 f64：8 bytes/value
//!   Gorilla：1~2 bytes/value（價格變動小時）

use crate::types::Error;

// ─── Bit Writer ───────────────────────────────────────────────────────────────

pub struct BitWriter {
    bytes:   Vec<u8>,
    current: u8,
    bit_pos: u8, // 下一個要寫的 bit 在 current byte 的位置（0=MSB）
}

impl BitWriter {
    pub fn new() -> Self {
        BitWriter { bytes: Vec::new(), current: 0, bit_pos: 0 }
    }

    #[inline]
    pub fn write_bit(&mut self, bit: bool) {
        if bit {
            self.current |= 1 << (7 - self.bit_pos);
        }
        self.bit_pos += 1;
        if self.bit_pos == 8 {
            self.bytes.push(self.current);
            self.current = 0;
            self.bit_pos = 0;
        }
    }

    /// 寫入 value 的最低 n 個 bit（MSB first）
    #[inline]
    pub fn write_bits(&mut self, value: u64, n: u8) {
        for i in (0..n).rev() {
            self.write_bit((value >> i) & 1 == 1);
        }
    }

    pub fn finish(mut self) -> Vec<u8> {
        if self.bit_pos > 0 {
            self.bytes.push(self.current);
        }
        self.bytes
    }
}

// ─── Bit Reader ───────────────────────────────────────────────────────────────

pub struct BitReader<'a> {
    bytes:    &'a [u8],
    byte_pos: usize,
    bit_pos:  u8, // 下一個要讀的 bit 在當前 byte 的位置（0=MSB）
}

impl<'a> BitReader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        BitReader { bytes, byte_pos: 0, bit_pos: 0 }
    }

    #[inline]
    pub fn read_bit(&mut self) -> Option<bool> {
        if self.byte_pos >= self.bytes.len() {
            return None;
        }
        let bit = (self.bytes[self.byte_pos] >> (7 - self.bit_pos)) & 1 == 1;
        self.bit_pos += 1;
        if self.bit_pos == 8 {
            self.byte_pos += 1;
            self.bit_pos  = 0;
        }
        Some(bit)
    }

    #[inline]
    pub fn read_bits(&mut self, n: u8) -> Option<u64> {
        let mut value = 0u64;
        for _ in 0..n {
            value = (value << 1) | (self.read_bit()? as u64);
        }
        Some(value)
    }
}

// ─── Gorilla Encoder ─────────────────────────────────────────────────────────

pub struct GorillaEncoder {
    last_value:    u64,
    last_leading:  u8,
    last_trailing: u8,
    output:        BitWriter,
    count:         usize,
}

impl GorillaEncoder {
    pub fn new() -> Self {
        GorillaEncoder {
            last_value:    0,
            last_leading:  0,
            last_trailing: 0,
            output:        BitWriter::new(),
            count:         0,
        }
    }

    /// 編碼一個 f64 值
    pub fn encode(&mut self, value: f64) {
        let bits = value.to_bits();
        if self.count == 0 {
            // 第一個值：完整儲存 64 bits
            self.output.write_bits(bits, 64);
            self.last_value    = bits;
            self.last_leading  = 0;
            self.last_trailing = 0;
        } else {
            let xor = bits ^ self.last_value;
            if xor == 0 {
                // 與前一個值相同：寫 0 bit
                self.output.write_bit(false);
            } else {
                self.output.write_bit(true);
                let leading  = xor.leading_zeros() as u8;
                let trailing = xor.trailing_zeros() as u8;
                // 有效位元長度
                let meaningful = 64u8.saturating_sub(leading).saturating_sub(trailing);

                if leading >= self.last_leading && trailing >= self.last_trailing {
                    // 可以複用前一個 XOR 的 leading/trailing 範圍
                    self.output.write_bit(false);
                    let meaningful_prev = 64u8
                        .saturating_sub(self.last_leading)
                        .saturating_sub(self.last_trailing);
                    let significant = (xor >> self.last_trailing) & mask(meaningful_prev);
                    self.output.write_bits(significant, meaningful_prev);
                } else {
                    // 需要重新記錄 leading/trailing
                    self.output.write_bit(true);
                    self.output.write_bits(leading as u64, 5);
                    self.output.write_bits(meaningful as u64, 6);
                    let significant = (xor >> trailing) & mask(meaningful);
                    self.output.write_bits(significant, meaningful);
                    self.last_leading  = leading;
                    self.last_trailing = trailing;
                }
            }
            self.last_value = bits;
        }
        self.count += 1;
    }

    pub fn finish(self) -> Vec<u8> {
        self.output.finish()
    }
}

// ─── Gorilla Decoder ─────────────────────────────────────────────────────────

pub struct GorillaDecoder<'a> {
    last_value:    u64,
    last_leading:  u8,
    last_trailing: u8,
    input:         BitReader<'a>,
    decoded:       usize,
}

impl<'a> GorillaDecoder<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        GorillaDecoder {
            last_value:    0,
            last_leading:  0,
            last_trailing: 0,
            input:         BitReader::new(data),
            decoded:       0,
        }
    }

    /// 解碼下一個 f64，回傳 None 表示資料不足
    pub fn decode_next(&mut self) -> Option<f64> {
        if self.decoded == 0 {
            // 讀取第一個完整值
            let bits = self.input.read_bits(64)?;
            self.last_value = bits;
            self.decoded += 1;
            return Some(f64::from_bits(bits));
        }

        let control = self.input.read_bit()?;
        if !control {
            // XOR = 0，與前一個值相同
            self.decoded += 1;
            return Some(f64::from_bits(self.last_value));
        }

        let reuse = self.input.read_bit()?;
        let xor = if !reuse {
            // 複用前一個 window
            let meaningful = 64u8
                .saturating_sub(self.last_leading)
                .saturating_sub(self.last_trailing);
            let significant = self.input.read_bits(meaningful)?;
            significant << self.last_trailing
        } else {
            // 讀取新的 leading/trailing
            let leading    = self.input.read_bits(5)? as u8;
            let meaningful = self.input.read_bits(6)? as u8;
            let trailing   = 64u8.saturating_sub(leading).saturating_sub(meaningful);
            let significant = self.input.read_bits(meaningful)?;
            self.last_leading  = leading;
            self.last_trailing = trailing;
            significant << trailing
        };

        let bits = self.last_value ^ xor;
        self.last_value = bits;
        self.decoded += 1;
        Some(f64::from_bits(bits))
    }
}

// ─── 便利函數 ─────────────────────────────────────────────────────────────────

/// 壓縮一個 f64 切片
pub fn encode_floats(values: &[f64]) -> Vec<u8> {
    if values.is_empty() {
        return Vec::new();
    }
    let mut enc = GorillaEncoder::new();
    for &v in values {
        enc.encode(v);
    }
    enc.finish()
}

/// 解壓縮，需要指定 count
pub fn decode_floats(data: &[u8], count: usize) -> Result<Vec<f64>, Error> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let mut dec = GorillaDecoder::new(data);
    let mut result = Vec::with_capacity(count);
    for i in 0..count {
        match dec.decode_next() {
            Some(v) => result.push(v),
            None    => {
                return Err(Error::Corruption(format!(
                    "Gorilla decoder: expected {} values, got {}",
                    count, i
                )))
            }
        }
    }
    Ok(result)
}

#[inline]
fn mask(n: u8) -> u64 {
    if n >= 64 { u64::MAX } else { (1u64 << n) - 1 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_value() {
        let values = vec![185.20_f64];
        let enc = encode_floats(&values);
        let dec = decode_floats(&enc, 1).unwrap();
        assert_eq!(values, dec);
    }

    #[test]
    fn test_identical_values() {
        let values = vec![185.20_f64; 100];
        let enc = encode_floats(&values);
        let dec = decode_floats(&enc, 100).unwrap();
        assert_eq!(values, dec);
        // 幾乎所有值都是 0 bit，非常壓縮
        println!("identical values enc size: {} bytes (raw={})", enc.len(), 100 * 8);
    }

    #[test]
    fn test_stock_prices() {
        let prices: Vec<f64> = vec![
            185.20, 185.35, 185.28, 185.41, 185.15, 185.60, 185.55, 185.72,
            185.68, 185.80, 185.75, 185.90, 186.00, 185.95, 186.10, 186.05,
        ];
        let enc = encode_floats(&prices);
        let dec = decode_floats(&enc, prices.len()).unwrap();
        for (a, b) in prices.iter().zip(dec.iter()) {
            assert_eq!(a.to_bits(), b.to_bits(), "price mismatch: {} vs {}", a, b);
        }
        println!(
            "stock prices: {} floats, raw={} bytes, enc={} bytes, ratio={:.2}x",
            prices.len(),
            prices.len() * 8,
            enc.len(),
            (prices.len() * 8) as f64 / enc.len() as f64
        );
    }

    #[test]
    fn test_bit_writer_reader() {
        let mut w = BitWriter::new();
        w.write_bits(0b10110011, 8);
        w.write_bit(true);
        w.write_bit(false);
        w.write_bits(0b111, 3);
        let bytes = w.finish();

        let mut r = BitReader::new(&bytes);
        let v = r.read_bits(8).unwrap();
        assert_eq!(v, 0b10110011);
        assert_eq!(r.read_bit().unwrap(), true);
        assert_eq!(r.read_bit().unwrap(), false);
        assert_eq!(r.read_bits(3).unwrap(), 0b111);
    }

    #[test]
    fn test_zeros_and_ones() {
        let values: Vec<f64> = vec![0.0, 1.0, 2.0, 3.0, 0.0, -1.0];
        let enc = encode_floats(&values);
        let dec = decode_floats(&enc, values.len()).unwrap();
        assert_eq!(values, dec);
    }
}
