// Copyright 2025-2026 Maurice S. Barnum
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Tests for shard assignment stream failover when server 0 dies.

#![cfg(not(miri))]

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use futures_core::future::BoxFuture;
use mauricebarnum_oxia_client::Client;
use mauricebarnum_oxia_client::config;
use mauricebarnum_oxia_client::discovery::CoordinatorServiceDiscovery;
use mauricebarnum_oxia_client::discovery::IntoServiceDiscovery;
use mauricebarnum_oxia_client::discovery::ServiceDiscovery;
use mauricebarnum_oxia_client::discovery::StaticServiceDiscovery;

mod common;
use common::TestCluster;

/// A client that retries transient failures.
///
/// Retries alone are not enough to recover from a killed leader: they only succeed
/// once the shard assignment task has reconnected through service discovery and
/// published the new leaders.
fn failover_config(discovery: impl IntoServiceDiscovery) -> Arc<config::Config> {
    config::Config::builder()
        .service_discovery(discovery)
        .request_timeout(Duration::from_secs(30))
        .retry(config::RetryConfig::new(10, Duration::from_millis(200)))
        .retry_on_stale_shard_map(true)
        .build()
}

/// Write some keys, kill server 0, then verify every read and write succeeds.
///
/// The cluster uses RF=3 with 3 servers, so every shard remains available after
/// the kill.  Electing the new leaders takes time, though, and until the client
/// learns about them its requests to the old leader fail; the retries absorb
/// those failures.
async fn assert_failover(
    client: &Client,
    cluster: &mut TestCluster,
    prefix: &str,
) -> anyhow::Result<()> {
    for i in 0..20 {
        client
            .put(format!("{prefix}{i}"), format!("value-{i}"))
            .await?;
    }

    tracing::info!("killing server 0");
    cluster.kill_server(0)?;

    for i in 0..20 {
        let key = format!("{prefix}{i}");
        let r = client
            .get(&key)
            .await?
            .unwrap_or_else(|| panic!("key {key} should still exist after failover"));
        let v = r.value.expect("should have value");
        assert_eq!(v.as_ref(), format!("value-{i}").as_bytes());
    }

    for i in 20..30 {
        client
            .put(format!("{prefix}{i}"), format!("value-{i}"))
            .await?;
    }

    Ok(())
}

/// Start a 3-server cluster, connect a client with `additional_service_addrs`
/// pointing to servers 1 and 2, write some keys, kill server 0, and verify
/// the client recovers by reconnecting the assignment stream to another server.
#[test_log::test(tokio::test)]
async fn test_failover_on_server0_kill() -> anyhow::Result<()> {
    let mut cluster = TestCluster::start(3, 3, 4).await?;

    // Connect with all server addresses so the client can fail over
    let cfg = failover_config(StaticServiceDiscovery::new(cluster.server_addrs()));

    let mut client = Client::new(cfg);
    client.connect().await?;

    assert_failover(&client, &mut cluster, "failover-key-").await
}

/// Start a 3-server cluster, connect a client with `coordinator_addr` so it
/// discovers server addresses via `ListDataServers`, then verify failover works.
#[test_log::test(tokio::test)]
async fn test_coordinator_bootstrap() -> anyhow::Result<()> {
    let mut cluster = TestCluster::start(3, 3, 4).await?;

    // Connect with coordinator_addr for address discovery
    let cfg = failover_config(CoordinatorServiceDiscovery::new(
        cluster.coordinator_admin_addr().to_owned(),
    ));

    let mut client = Client::new(cfg);
    client.connect().await?;

    assert_failover(&client, &mut cluster, "coord-key-").await
}

/// Discovery provider that pins the initial connection to one server and returns
/// fallback servers on subsequent lookups, guaranteeing that killing the initial
/// server disconnects the shard assignment stream.
#[derive(Debug)]
struct PinnedThenFallbackDiscovery {
    initial: String,
    fallback: Vec<String>,
    calls: Arc<AtomicUsize>,
}

impl PinnedThenFallbackDiscovery {
    fn new(initial: String, fallback: Vec<String>) -> (Self, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                initial,
                fallback,
                calls: Arc::clone(&calls),
            },
            calls,
        )
    }
}

impl ServiceDiscovery for PinnedThenFallbackDiscovery {
    fn addresses(&self) -> BoxFuture<'_, Vec<String>> {
        let n = self.calls.fetch_add(1, Ordering::Relaxed);
        let addrs = if n == 0 {
            vec![self.initial.clone()]
        } else {
            self.fallback.clone()
        };
        Box::pin(std::future::ready(addrs))
    }
}

/// Deterministically verify shard assignment stream failover by pinning the
/// initial assignment stream to server 0, killing server 0, and confirming
/// discovery is re-queried and all reads/writes succeed.
#[test_log::test(tokio::test)]
async fn test_assignment_stream_failover_guaranteed() -> anyhow::Result<()> {
    let mut cluster = TestCluster::start(3, 3, 4).await?;
    let addrs = cluster.server_addrs();
    let (discovery, calls) =
        PinnedThenFallbackDiscovery::new(addrs[0].clone(), addrs[1..].to_vec());

    let mut client = Client::new(failover_config(discovery));
    client.connect().await?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    assert_failover(&client, &mut cluster, "pinned-failover-").await?;
    assert!(
        calls.load(Ordering::Relaxed) >= 2,
        "expected shard assignment task to re-query service discovery after server 0 died"
    );

    Ok(())
}

/// Verify that a client with no retries configured surfaces only retryable
/// errors during failover, advances its shard map epoch once the assignment
/// stream reconnects, and then completes all operations cleanly without retries.
#[test_log::test(tokio::test)]
async fn test_failover_recovery_without_retries() -> anyhow::Result<()> {
    let mut cluster = TestCluster::start(3, 3, 4).await?;
    let addrs = cluster.server_addrs();
    let (discovery, calls) =
        PinnedThenFallbackDiscovery::new(addrs[0].clone(), addrs[1..].to_vec());

    let cfg = config::Config::builder()
        .service_discovery(discovery)
        .request_timeout(Duration::from_secs(5))
        .build();
    let mut client = Client::new(cfg);
    client.connect().await?;

    for i in 0..40 {
        client
            .put(format!("no-retry-key-{i}"), format!("value-{i}"))
            .await?;
    }

    let epoch_before = client.epoch()?;
    tracing::info!("killing server 0");
    cluster.kill_server(0)?;

    // Wait for the shard map to receive an update after failover.
    let epoch_after = client
        .wait_for_update(epoch_before, Duration::from_secs(10))
        .await?;
    assert!(epoch_after > epoch_before);

    // Poll without client-side retries until all 40 keys across all shards succeed.
    // Every transient error observed during election must be classified retryable.
    let start = Instant::now();
    loop {
        let mut all_ok = true;
        for i in 0..40 {
            let key = format!("no-retry-key-{i}");
            match client.put(&key, format!("updated-{i}")).await {
                Ok(_) => {}
                Err(e) => {
                    assert!(
                        e.is_retryable(),
                        "non-retryable error during failover for {key}: {e:?}"
                    );
                    all_ok = false;
                }
            }
        }
        if all_ok {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "no-retry client did not recover within 10s"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert!(
        calls.load(Ordering::Relaxed) >= 2,
        "expected assignment stream failover to re-query service discovery"
    );

    // Once recovered, a full burst of reads, writes, and deletes must succeed
    // with zero retries.
    for i in 0..40 {
        let key = format!("no-retry-key-{i}");
        let r = client
            .get(&key)
            .await?
            .unwrap_or_else(|| panic!("{key} missing after failover"));
        assert_eq!(r.value.as_deref(), Some(format!("updated-{i}").as_bytes()));
        client.put(&key, format!("final-{i}")).await?;
        client.delete(&key).await?;
    }

    Ok(())
}
