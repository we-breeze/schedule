//! Redis implementations of the provider-independent scheduling contracts.
//! Connections are constructed as one logical shard. Every state transition is
//! an atomic Lua script on the writer; no blocking consumer uses a shared socket.
#![doc = include_str!("../README.md")]

mod jobs;
mod locks;
pub use locks::{LockKeyPolicy, RedisLockProvider};

use brz_redis::{Redis, RedisService, RedisServiceOptions};
use brz_schedule::{Error, Result};
use serde_json::Value;
use std::time::Duration;

#[derive(Clone)]
pub struct RedisConfig {
    /// Breeze endpoint syntax: host:port:database.
    pub endpoint: String,
    pub password: Option<String>,
    pub namespace: String,
    /// Maximum number of queued and running jobs combined.
    pub capacity: usize,
    /// Terminal retention bounds the idempotency horizon. Fixed-delay
    /// predecessors remain pinned until their next occurrence is persisted.
    pub retained_terminal: usize,
}

impl std::fmt::Debug for RedisConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisConfig")
            .field("endpoint", &self.endpoint)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("namespace", &self.namespace)
            .field("capacity", &self.capacity)
            .field("retained_terminal", &self.retained_terminal)
            .finish()
    }
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            endpoint: "127.0.0.1:6379:0".into(),
            password: None,
            namespace: "brz:schedule:v1".into(),
            capacity: 10_000,
            retained_terminal: 10_000,
        }
    }
}

#[derive(Clone)]
pub struct RedisProvider {
    redis: RedisService,
    config: RedisConfig,
    keys: Vec<String>,
    effects_replication: bool,
}

impl RedisProvider {
    /// Select the lock-key contract explicitly. Raw keys are passed unchanged.
    pub fn locks(&self, policy: LockKeyPolicy) -> RedisLockProvider {
        RedisLockProvider::new(self.redis.clone(), policy)
    }
    pub async fn connect(config: RedisConfig) -> Result<Self> {
        if config.namespace.is_empty()
            || config.capacity == 0
            || config.retained_terminal == 0
            || config.capacity > 100_000
            || config.retained_terminal > 100_000
        {
            return Err(Error::Invalid(
                "namespace and bounded capacities must be valid (1..=100000)".into(),
            ));
        }
        let options = RedisServiceOptions::default()
            .with_password(config.password.clone())
            .with_resource_name("schedule")
            .with_timeout(Duration::from_secs(5));
        let redis = RedisService::single_with_options(config.endpoint.clone(), options)
            .await
            .map_err(provider_error)?;
        let keys = [
            "jobs",
            "ready",
            "inflight",
            "terminal",
            "scopes",
            "schedules",
            "schedule-due",
            "pins",
            "expiry",
        ]
        .iter()
        .map(|suffix| format!("{}:{suffix}", config.namespace))
        .collect();
        // Compatible servers may report the same version but expose different Lua APIs.
        let effects_replication = redis
            .eval(
                "return redis.replicate_commands and redis.replicate_commands() and 1 or 0",
                &[config.namespace.as_str()],
                &[] as &[&str],
            )
            .await
            .map_err(provider_error)?;
        Ok(Self {
            effects_replication,
            redis,
            config,
            keys,
        })
    }

    async fn operation(&self, operation: &str, payload: Value) -> Result<Value> {
        let payload = serde_json::to_string(&payload)?;
        // Older Redis implementations reject writes after TIME inside Lua.
        // Sample on the same writer only for mutations that depend on time.
        let now = if !self.effects_replication && matches!(operation, "claim" | "renew" | "finish")
        {
            let (seconds, micros): (i64, i64) = self
                .redis
                .command(brz_redis::cmd("TIME"))
                .await
                .map_err(provider_error)?;
            (seconds * 1000 + micros / 1000).to_string()
        } else {
            String::new()
        };
        self.eval_state(operation, &payload, &now).await
    }

    async fn eval_state(&self, operation: &str, payload: &str, now: &str) -> Result<Value> {
        let keys = self.keys.iter().map(String::as_str).collect::<Vec<_>>();
        let result: String = self
            .redis
            .eval(
                include_str!("state.lua"),
                keys.as_slice(),
                &[operation, payload, now],
            )
            .await
            .map_err(provider_error)?;
        let value: Value = serde_json::from_str(&result)?;
        match value.get("error").and_then(Value::as_str) {
            Some("capacity") => Err(Error::Capacity),
            Some(error) => Err(Error::Provider(error.to_owned())),
            None => Ok(value),
        }
    }
}

fn provider_error(error: brz_redis::RedisError) -> Error {
    Error::Provider(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "integration-tests")]
    #[tokio::test]
    async fn delayed_legacy_requests_cannot_use_an_expired_lease() -> Result<()> {
        use brz_schedule::{Job, JobProvider};
        use serde_json::json;

        let provider = RedisProvider::connect(RedisConfig {
            endpoint: std::env::var("BRZ_SCHEDULE_TEST_REDIS").unwrap(),
            namespace: format!("brz:schedule:test:{}", uuid::Uuid::new_v4()),
            ..Default::default()
        })
        .await?;
        let mut job = Job::new("late", "kind", ())?;
        job.run_at_ms = 1;
        provider.submit(job).await?;

        // Replay a request sampled at 1 ms. Its absolute deadline has passed
        // even though an owner checking only the sample would still be valid.
        let claim = json!({"owner":"a","nonce":"n","kinds":["kind"],"limit":1,
            "lease_ms":1000,"capacity":1,"retention":1});
        assert_eq!(
            provider
                .eval_state("claim", &claim.to_string(), "1")
                .await?,
            json!([])
        );
        let token = provider.get("late").await?.unwrap().owner_token.unwrap();
        let finish = json!({"id":"late","token":token,"completion":"Cancelled","retention":1});
        assert_eq!(
            provider
                .eval_state("finish", &finish.to_string(), "2")
                .await?,
            false
        );
        let renew = json!({"id":"late","token":token,"lease_ms":5000});
        assert_eq!(
            provider
                .eval_state("renew", &renew.to_string(), "2")
                .await?,
            false
        );
        assert_eq!(
            provider.claim("b", &["kind".into()], 1, 5000).await?.len(),
            1
        );
        Ok(())
    }

    #[test]
    fn debug_redacts_password() {
        let config = RedisConfig {
            password: Some("sensitive-test-password".into()),
            ..Default::default()
        };
        let debug = format!("{config:?}");
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("sensitive-test-password"));
    }
}
