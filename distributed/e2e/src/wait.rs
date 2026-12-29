// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Polling for state that containers reach on their own time.

use std::time::Duration;

use crate::Result;

/// How often [`eventually`] checks.
pub const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Calls `check` every [`POLL_INTERVAL`] until it returns `Ok(Some(_))`, and returns that value.
///
/// `Ok(None)` and errors both mean "not yet". Once `timeout` passes, returns an error naming
/// `what` and the last error `check` returned, if any. A call of `check` still running at the
/// deadline is cancelled, so that a hung check cannot stall the caller past `timeout`.
pub async fn eventually<T, F, Fut>(what: &str, timeout: Duration, mut check: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<T>>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last_error = None;
    loop {
        match tokio::time::timeout_at(deadline, check()).await {
            Ok(Ok(Some(value))) => return Ok(value),
            Ok(Ok(None)) => {}
            Ok(Err(err)) => last_error = Some(err),
            Err(_elapsed) => {}
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            let cause = last_error.map_or_else(String::new, |err| format!(": {err}"));
            return Err(format!("timed out after {timeout:?} waiting for {what}{cause}").into());
        }
        tokio::time::sleep(POLL_INTERVAL.min(deadline - now)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn returns_the_first_value_and_reports_the_last_error() {
        let mut calls = 0;
        let value = eventually("three calls", Duration::from_secs(5), || {
            calls += 1;
            let calls = calls;
            async move {
                match calls {
                    1 => Err("not up".into()),
                    2 => Ok(None),
                    _ => Ok(Some(calls)),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(value, 3);

        let err = eventually::<(), _, _>("nothing", Duration::from_secs(1), || async {
            Err("connection refused".into())
        })
        .await
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "timed out after 1s waiting for nothing: connection refused"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_check_times_out_at_the_deadline_with_the_last_error() {
        let start = tokio::time::Instant::now();
        let mut calls = 0;
        let err = eventually::<(), _, _>("a hung check", Duration::from_secs(5), || {
            calls += 1;
            let calls = calls;
            async move {
                if calls == 1 {
                    return Err("not up".into());
                }
                std::future::pending().await
            }
        })
        .await
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "timed out after 5s waiting for a hung check: not up"
        );
        assert_eq!(start.elapsed(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_sleep_ends_at_the_deadline() {
        let start = tokio::time::Instant::now();
        eventually::<(), _, _>("nothing", Duration::from_millis(300), || async { Ok(None) })
            .await
            .unwrap_err();
        // Polls at 0 and 250ms, then sleeps only the 50ms left instead of a whole interval.
        assert_eq!(start.elapsed(), Duration::from_millis(300));
    }
}
