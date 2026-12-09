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
use std::time::Duration;

use mauricebarnum_oxia_client::Client;
use mauricebarnum_oxia_client::config;
use mauricebarnum_oxia_client::discovery::CoordinatorServiceDiscovery;
use mauricebarnum_oxia_client::discovery::IntoServiceDiscovery;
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
