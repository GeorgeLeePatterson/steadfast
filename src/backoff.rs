use std::time::Duration;

use rand::Rng;

pub const MAX_RETRY_BACKOFF_MILLIS: u64 = 180_000;
pub const MAX_GLOBAL_RECOVERY_ATTEMPTS: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MaxRetriesReached;

impl std::error::Error for MaxRetriesReached {}

impl std::fmt::Display for MaxRetriesReached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Maximum number of retries reached")
    }
}

/// Calculate backoff with exponential growth and jitter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Backoff {
    Slow,
    Fast,
    #[default]
    Default,
}

/// Calculate backoff with exponential growth and jitter.
/// Offers different base durations for flexibility.
///
/// Default `max` is [`MAX_RETRY_BACKOFF_MILLIS`] ms.
pub fn calculate_backoff(
    r: u8,
    version: Option<Backoff>,
    max: Option<u64>,
    delay: Option<u16>,
) -> Duration {
    let max = max.unwrap_or(MAX_RETRY_BACKOFF_MILLIS);
    let base = match version.unwrap_or_default() {
        Backoff::Fast => 100,    // Original: 200–899 ms range
        Backoff::Default => 500, // Recommended: 500–2499 ms range
        Backoff::Slow => 1000,   // Conservative: 1000–4999 ms range
    };

    let backoff = 2_u64.pow(u32::from(r)) * base;
    let jitter = rand::rng().random_range(0..500);
    Duration::from_millis(backoff.min(max) + jitter + u64::from(delay.unwrap_or(0)))
}

/// Helper function to retry with jitter
pub async fn wait_backoff(r: u8, version: Option<Backoff>, max: Option<u64>, delay: Option<u16>) {
    tokio::time::sleep(calculate_backoff(r, version, max, delay)).await;
}

/// Fallback is a general purpose trait to indicate a type can react to failure.
///
/// Fallback is reactive and is useful to react to errors, allowing a type to modify its
/// behavior in response.
pub trait Fallback<Reason> {
    /// # Errors
    fn fallback(
        &self,
        reason: Reason,
    ) -> Result<Option<Self>, Box<dyn std::error::Error + Send + Sync>>
    where
        Self: Sized;
}

/// Adaptable is a trait that allows a type to modify itself based on provided
/// capabilities.
///
/// Adaptable is proactive and is useful in situations where capabilities are known ahead
/// of time.
pub trait Adaptable {
    type Capability;
    type Context;

    fn adapt(&self, capability: &Self::Capability, ctx: Self::Context) -> Option<Self>
    where
        Self: Sized;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BackoffManager {
    attempts:     u8,
    speed:        Backoff,
    max_attempts: Option<u8>,
    max:          Option<u64>,
    delay:        Option<u16>,
}

impl BackoffManager {
    pub fn new(speed: Option<Backoff>) -> Self {
        // Default to faster backoff
        let speed = speed.unwrap_or(Backoff::Fast);
        Self { attempts: 0, speed, max_attempts: None, max: None, delay: None }
    }

    #[must_use]
    pub fn with_max(mut self, max: u64) -> Self {
        self.max = Some(max);
        self
    }

    #[must_use]
    pub fn with_delay(mut self, delay: u16) -> Self {
        self.delay = Some(delay);
        self
    }

    #[must_use]
    pub fn with_max_attempts(mut self, max: u8) -> Self {
        self.max_attempts = Some(max);
        self
    }

    /// # Errors
    /// - [`MaxRetriesReached`] if the maximum number of attempts is reached.
    pub async fn wait(&mut self) -> Result<(), MaxRetriesReached> {
        self.attempts += 1;
        if self.max_attempts.is_some_and(|m| self.attempts > m) {
            return Err(MaxRetriesReached);
        }
        wait_backoff(self.attempts, Some(self.speed), self.max, self.delay).await;
        Ok(())
    }
}
