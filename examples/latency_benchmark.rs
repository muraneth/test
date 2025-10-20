/// Latency Benchmark Example
/// 
/// Measures end-to-end latency from WebSocket receive to event processing.
/// Compares different optimization strategies.

use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter,
    public_client::{
        bybit::exchange::BybitExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use chrono::Utc;
use std::collections::VecDeque;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Latency Benchmark ===\n");

    // Test 1: With local orderbook maintenance
    println!("Test 1: With Local Orderbook Maintenance");
    let stats1 = run_benchmark(true).await?;
    print_stats("With Orderbook", &stats1);
    
    // Test 2: Without local orderbook maintenance (faster)
    println!("\nTest 2: Without Local Orderbook Maintenance");
    let stats2 = run_benchmark(false).await?;
    print_stats("Raw Updates Only", &stats2);
    
    println!("\n=== Summary ===");
    println!("Maintaining local orderbooks adds ~{:.1}us average latency",
        stats1.avg - stats2.avg);
    println!("\nRecommendation:");
    if stats2.avg < 50.0 {
        println!("✓ Excellent latency! Current setup is optimal for HFT.");
    } else if stats2.avg < 100.0 {
        println!("✓ Good latency. Suitable for most trading applications.");
    } else {
        println!("⚠ Consider optimizations if low latency is critical.");
    }

    Ok(())
}

async fn run_benchmark(maintain_local: bool) -> Result<LatencyStats, Box<dyn std::error::Error>> {
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(10000);
    
    let adapter = ChannelAdapter::new(
        ExchangeType::Bybit,
        sender,
        maintain_local,
    );
    
    let mut exchange = BybitExchange::new()
        .init_public_clients(1, Some(adapter));
    
    tokio::spawn(async move {
        let _ = exchange.initialization().await;
        let _ = exchange.subscribe_market_data(&["BTCUSDT".to_string()]).await;
    });

    let mut latencies = VecDeque::new();
    let max_samples = 1000;
    let mut count = 0;

    while let Some(event) = receiver.recv().await {
        if let OrderbookEvent::Update(update) = event {
            let now = Utc::now().timestamp_micros() as u64;
            let latency_us = now.saturating_sub(update.local_timestamp_micros);
            
            // Ignore first few samples (warmup)
            if count > 10 {
                latencies.push_back(latency_us);
                if latencies.len() > max_samples {
                    latencies.pop_front();
                }
            }
            
            count += 1;
            if count >= max_samples + 10 {
                break;
            }
        }
    }

    Ok(calculate_stats(latencies))
}

fn calculate_stats(mut latencies: VecDeque<u64>) -> LatencyStats {
    if latencies.is_empty() {
        return LatencyStats::default();
    }

    let mut sorted: Vec<u64> = latencies.iter().copied().collect();
    sorted.sort_unstable();

    let sum: u64 = sorted.iter().sum();
    let avg = sum as f64 / sorted.len() as f64;
    
    let p50 = sorted[sorted.len() * 50 / 100];
    let p90 = sorted[sorted.len() * 90 / 100];
    let p99 = sorted[sorted.len() * 99 / 100];
    let max = *sorted.last().unwrap();
    let min = *sorted.first().unwrap();

    LatencyStats {
        avg,
        min,
        max,
        p50,
        p90,
        p99,
        samples: sorted.len(),
    }
}

fn print_stats(label: &str, stats: &LatencyStats) {
    println!("{}:", label);
    println!("  Samples: {}", stats.samples);
    println!("  Average: {:.1} μs", stats.avg);
    println!("  Median:  {} μs", stats.p50);
    println!("  P90:     {} μs", stats.p90);
    println!("  P99:     {} μs", stats.p99);
    println!("  Min:     {} μs", stats.min);
    println!("  Max:     {} μs", stats.max);
}

#[derive(Default)]
struct LatencyStats {
    avg: f64,
    min: u64,
    max: u64,
    p50: u64,
    p90: u64,
    p99: u64,
    samples: usize,
}

