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

#![cfg(not(miri))]

use std::time::Duration;

use mauricebarnum_oxia_client::config;
use tracing::info;

mod common;
use common::TestResultExt;

async fn do_test_disconnect(retry: bool) -> anyhow::Result<()> {
    let mut server = common::TestServer::start()?;
    let builder = config::Config::builder()
        .max_parallel_requests(3)
        .request_timeout(Duration::from_millis(300))
        .session_timeout(Duration::from_millis(2001))
        .maybe_retry(if retry {
            Some(config::RetryConfig::new(3, Duration::from_millis(100)))
        } else {
            None
        });

    let client = server.connect_with(builder).await?;
    assert_eq!(None, trace_err!(client.get("foo").await)?);

    trace_err!(client.put("foo", "bar").await)?;
    assert!(trace_err!(client.get("foo").await)?.is_some());

    info!("restarting test server");
    trace_err!(server.restart())?;

    let r = trace_err!(client.get("foo").await)?;
    info!(op = "get", ?r);
    assert!(r.is_some());

    Ok(())
}

#[test_log::test(tokio::test)]
async fn test_disconnect() -> anyhow::Result<()> {
    do_test_disconnect(true).await
}

#[test_log::test(tokio::test)]
async fn test_disconnect_fail() {
    let r = do_test_disconnect(false).await;
    assert!(r.is_err());
}

/// Verify behavior when the server is actually down during client calls,
/// then comes back up on the same address: calls during the outage fail
/// promptly with retryable errors, and the same no-retry client recovers
/// automatically once the server is reachable again.
#[test_log::test(tokio::test)]
async fn test_disconnect_outage_and_recovery() -> anyhow::Result<()> {
    let mut server = common::TestServer::start()?;
    let builder = config::Config::builder().request_timeout(Duration::from_secs(5));
    let client = server.connect_with(builder).await?;

    trace_err!(client.put("foo", "bar").await)?;
    assert!(trace_err!(client.get("foo").await)?.is_some());

    info!("stopping test server");
    trace_err!(server.shutdown())?;

    let get_err = client
        .get("foo")
        .await
        .expect_err("get should fail while server is down");
    assert!(
        get_err.is_retryable(),
        "outage get error should be retryable, got: {get_err:?}"
    );

    let put_err = client
        .put("during-outage", "val")
        .await
        .expect_err("put should fail while server is down");
    assert!(
        put_err.is_retryable(),
        "outage put error should be retryable, got: {put_err:?}"
    );

    info!("restarting test server after outage");
    trace_err!(server.start_again())?;

    let got =
        trace_err!(client.get("foo").await)?.expect("key should still exist after server returns");
    assert_eq!(got.value.as_deref(), Some(b"bar".as_slice()));

    trace_err!(client.put("after-outage", "ok").await)?;
    let got2 = trace_err!(client.get("after-outage").await)?
        .expect("key written after recovery should exist");
    assert_eq!(got2.value.as_deref(), Some(b"ok".as_slice()));

    Ok(())
}

/// Verify that a no-retry client holding a cached connection to a restarted
/// server surfaces a retryable error on the broken connection and recovers
/// on subsequent calls without needing `Client::reconnect`.
#[test_log::test(tokio::test)]
async fn test_disconnect_recovers_after_restart_without_retries() -> anyhow::Result<()> {
    let mut server = common::TestServer::start()?;
    let builder = config::Config::builder().request_timeout(Duration::from_secs(5));
    let client = server.connect_with(builder).await?;

    trace_err!(client.put("foo", "bar").await)?;
    assert!(trace_err!(client.get("foo").await)?.is_some());

    info!("restarting test server");
    trace_err!(server.restart())?;

    if let Err(err) = client.get("foo").await {
        assert!(
            err.is_retryable(),
            "stale-channel error after restart should be retryable, got: {err:?}"
        );
    }

    let got = trace_err!(client.get("foo").await)?
        .expect("subsequent get should recover on fresh channel without retries");
    assert_eq!(got.value.as_deref(), Some(b"bar".as_slice()));

    trace_err!(client.put("after-restart", "ok").await)?;
    Ok(())
}
