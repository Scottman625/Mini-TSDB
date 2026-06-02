//! Integration tests for Mini TSDB

use mini_tsdb::db::TSDB;
use mini_tsdb::types::{Bar, Config, Symbol};

fn make_bars(n: usize, base_ts: i64, base_price: f64) -> Vec<Bar> {
    (0..n).map(|i| Bar {
        timestamp: base_ts + i as i64 * 60_000_000_000,
        open:      base_price + i as f64 * 0.01,
        high:      base_price + i as f64 * 0.01 + 0.10,
        low:       base_price + i as f64 * 0.01 - 0.10,
        close:     base_price + i as f64 * 0.01 + 0.05,
        volume:    10_000.0 + i as f64 * 10.0,
    }).collect()
}

#[test]
fn test_basic_write_and_read() {
    let dir = tempfile::TempDir::new().unwrap();
    let db  = TSDB::open(dir.path(), Config::default()).unwrap();
    let sym = Symbol::from_str("AAPL").unwrap();

    let bars = make_bars(200, 1_704_067_200_000_000_000, 185.0);
    db.write_bars(sym, &bars).unwrap();

    let result = db.query_bars(
        sym,
        bars.first().unwrap().timestamp,
        bars.last().unwrap().timestamp,
    ).unwrap();

    assert_eq!(result.len(), 200);
    for (got, want) in result.iter().zip(bars.iter()) {
        assert_eq!(got.timestamp, want.timestamp);
        assert!((got.close - want.close).abs() < 1e-9);
    }
}

#[test]
fn test_range_query_partial() {
    let dir  = tempfile::TempDir::new().unwrap();
    let db   = TSDB::open(dir.path(), Config::default()).unwrap();
    let sym  = Symbol::from_str("MSFT").unwrap();
    let bars = make_bars(1000, 0, 300.0);

    db.write_bars(sym, &bars).unwrap();

    // 只查前 100 個
    let end_ts = bars[99].timestamp;
    let result = db.query_bars(sym, 0, end_ts).unwrap();
    assert_eq!(result.len(), 100);
    assert_eq!(result[0].timestamp, bars[0].timestamp);
    assert_eq!(result[99].timestamp, bars[99].timestamp);
}

#[test]
fn test_multi_symbol_parallel_query() {
    let dir  = tempfile::TempDir::new().unwrap();
    let db   = TSDB::open(dir.path(), Config::default()).unwrap();

    let symbols: Vec<Symbol> = ["AAPL", "MSFT", "TSLA", "GOOG", "AMZN"]
        .iter()
        .map(|s| Symbol::from_str(s).unwrap())
        .collect();

    for (i, &sym) in symbols.iter().enumerate() {
        db.write_bars(sym, &make_bars(500, 1_000_000, 100.0 + i as f64 * 10.0)).unwrap();
    }

    let result = db.query_multi_bars(&symbols, 0, i64::MAX).unwrap();
    assert_eq!(result.len(), 5);
    for sym in &symbols {
        assert_eq!(result[sym].len, 500, "symbol {} has wrong bar count", sym);
    }
}

#[test]
fn test_flush_and_persist() {
    let dir  = tempfile::TempDir::new().unwrap();
    let sym  = Symbol::from_str("TSLA").unwrap();
    let bars = make_bars(100, 1_000_000_000, 200.0);

    {
        let db = TSDB::open(dir.path(), Config::default()).unwrap();
        db.write_bars(sym, &bars).unwrap();
        db.flush(sym).unwrap();
    }

    // 重新開啟，資料應該還在
    let db2    = TSDB::open(dir.path(), Config::default()).unwrap();
    let syms   = db2.list_symbols();
    assert!(syms.contains(&sym), "Symbol not found after reopen");

    let result = db2.query_bars(sym, 0, i64::MAX).unwrap();
    assert_eq!(result.len(), 100);
}

#[test]
fn test_compaction() {
    let dir    = tempfile::TempDir::new().unwrap();
    // 使用小 MemTable 觸發多次 flush
    let config = Config {
        memtable_size_bytes:   48 * 50, // ~50 bars
        l0_compaction_trigger: 2,
        ..Config::default()
    };
    let db  = TSDB::open(dir.path(), config).unwrap();
    let sym = Symbol::from_str("GOOG").unwrap();

    // 寫入 200 bars，應該觸發多次 flush 和 compaction
    let bars = make_bars(200, 0, 150.0);
    db.write_bars(sym, &bars).unwrap();
    db.compact(sym).unwrap();

    let result = db.query_bars(sym, 0, i64::MAX).unwrap();
    assert_eq!(result.len(), 200);
}

#[test]
fn test_large_dataset_compression() {
    let dir  = tempfile::TempDir::new().unwrap();
    let db   = TSDB::open(dir.path(), Config::default()).unwrap();
    let sym  = Symbol::from_str("SPY").unwrap();

    // 一年的 1 分鐘 bar（約 98,280 bars）
    let n    = 252 * 390; // 252 trading days × 390 min/day
    let bars = make_bars(n, 1_704_067_200_000_000_000, 450.0);

    db.write_bars(sym, &bars).unwrap();

    let result = db.query_bars(sym, 0, i64::MAX).unwrap();
    assert_eq!(result.len(), n);

    // 驗證所有資料正確
    for (i, (got, want)) in result.iter().zip(bars.iter()).enumerate() {
        assert_eq!(got.timestamp, want.timestamp, "ts mismatch at index {}", i);
        assert!(
            (got.close - want.close).abs() < 1e-6,
            "close mismatch at index {}: got {}, want {}",
            i, got.close, want.close
        );
    }
}
