//! Criterion 效能基準
//!
//! 執行：cargo bench

use criterion::{black_box, criterion_group, criterion_main, Criterion, BenchmarkId, Throughput};
use mini_tsdb::db::TSDB;
use mini_tsdb::encoding::{delta, gorilla};
use mini_tsdb::types::{Bar, Config, Symbol};

fn make_bars(n: usize, base_ts: i64) -> Vec<Bar> {
    (0..n).map(|i| Bar {
        timestamp: base_ts + i as i64 * 60_000_000_000,
        open:      185.0 + i as f64 * 0.01,
        high:      185.1 + i as f64 * 0.01,
        low:       184.9 + i as f64 * 0.01,
        close:     185.05 + i as f64 * 0.01,
        volume:    10_000.0 + i as f64,
    }).collect()
}

// ─── Encoding Benchmarks ─────────────────────────────────────────────────────

fn bench_delta_encoding(c: &mut Criterion) {
    let base: i64 = 1_704_067_200_000_000_000;
    let ts: Vec<i64> = (0..100_000).map(|i| base + i * 60_000_000_000).collect();

    c.bench_function("delta_encode_100k", |b| {
        b.iter(|| delta::encode_timestamps(black_box(&ts)))
    });

    let encoded = delta::encode_timestamps(&ts);
    c.bench_function("delta_decode_100k", |b| {
        b.iter(|| delta::decode_timestamps(black_box(&encoded), ts.len()).unwrap())
    });
}

fn bench_gorilla_encoding(c: &mut Criterion) {
    let prices: Vec<f64> = (0..100_000)
        .map(|i| 185.0 + (i as f64 * 0.001).sin() * 5.0)
        .collect();

    c.bench_function("gorilla_encode_100k", |b| {
        b.iter(|| gorilla::encode_floats(black_box(&prices)))
    });

    let encoded = gorilla::encode_floats(&prices);
    let raw_size = prices.len() * 8;
    let enc_size = encoded.len();
    println!(
        "Gorilla 100K floats: raw={} bytes, enc={} bytes, ratio={:.2}x",
        raw_size, enc_size, raw_size as f64 / enc_size as f64
    );

    c.bench_function("gorilla_decode_100k", |b| {
        b.iter(|| gorilla::decode_floats(black_box(&encoded), prices.len()).unwrap())
    });
}

// ─── TSDB Benchmarks ──────────────────────────────────────────────────────────

fn bench_write_bars(c: &mut Criterion) {
    let mut group = c.benchmark_group("write_bars");

    for n in [1_000usize, 10_000, 100_000] {
        group.throughput(Throughput::Elements(n as u64));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            let bars = make_bars(n, 1_704_067_200_000_000_000);
            b.iter(|| {
                let dir = tempfile::TempDir::new().unwrap();
                let db  = TSDB::open(dir.path(), Config::default()).unwrap();
                let sym = Symbol::from_str("AAPL").unwrap();
                db.write_bars(sym, black_box(&bars)).unwrap();
            });
        });
    }
    group.finish();
}

fn bench_query_bars(c: &mut Criterion) {
    let mut group = c.benchmark_group("query_bars");

    // 預先建立資料庫
    let dir  = tempfile::TempDir::new().unwrap();
    let db   = TSDB::open(dir.path(), Config::default()).unwrap();
    let sym  = Symbol::from_str("SPY").unwrap();
    let bars = make_bars(100_000, 1_704_067_200_000_000_000);
    db.write_bars(sym, &bars).unwrap();

    for n in [1_000usize, 10_000, 100_000] {
        group.throughput(Throughput::Elements(n as u64));
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            let end_ts = bars[n - 1].timestamp;
            b.iter(|| {
                db.query_bars(
                    black_box(sym),
                    black_box(bars[0].timestamp),
                    black_box(end_ts),
                ).unwrap()
            });
        });
    }
    group.finish();
}

fn bench_multi_symbol_query(c: &mut Criterion) {
    let dir     = tempfile::TempDir::new().unwrap();
    let db      = TSDB::open(dir.path(), Config::default()).unwrap();
    let sym_str = ["AAPL", "MSFT", "TSLA", "GOOG", "AMZN",
                   "META", "NVDA", "JPM",  "BAC",  "WMT"];
    let symbols: Vec<Symbol> = sym_str.iter()
        .map(|s| Symbol::from_str(s).unwrap())
        .collect();

    for (i, &sym) in symbols.iter().enumerate() {
        db.write_bars(sym, &make_bars(98_280, i as i64 * 1_000_000_000)).unwrap();
    }

    c.bench_function("query_10_symbols_1y", |b| {
        b.iter(|| {
            db.query_multi_bars(
                black_box(&symbols),
                black_box(0),
                black_box(i64::MAX),
            ).unwrap()
        });
    });
}

criterion_group!(
    benches,
    bench_delta_encoding,
    bench_gorilla_encoding,
    bench_write_bars,
    bench_query_bars,
    bench_multi_symbol_query,
);
criterion_main!(benches);
