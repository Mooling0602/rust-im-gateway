//! 登录失败退避。
//!
//! 单管理员场景下按进程全局计数，不依赖反向代理头；命中退避时由 HTTP 层返回
//! `429` 与 `Retry-After`，避免把口令校验暴露给无限次尝试。

use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

/// 连续失败多少次后开始退避。
const FAILURES_BEFORE_DELAY: u32 = 3;
/// 首次退避时长，之后按 2 的幂增长。
const BASE_DELAY: Duration = Duration::from_secs(1);
/// 单次退避上限。
const MAX_DELAY: Duration = Duration::from_secs(60);
/// 超过该时长没有新的失败时重置计数。
const RESET_AFTER: Duration = Duration::from_secs(15 * 60);

#[derive(Default)]
struct State {
    failures: u32,
    blocked_until: Option<Instant>,
    last_failure: Option<Instant>,
}

/// 进程内登录失败退避器。
#[derive(Default)]
pub struct LoginThrottle {
    state: Mutex<State>,
}

impl LoginThrottle {
    /// 创建空的退避器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 当前是否处于退避期；返回剩余等待时间。
    pub fn retry_after(&self, now: Instant) -> Option<Duration> {
        let mut state = self.lock();
        if state
            .last_failure
            .is_some_and(|last| elapsed(now, last) >= RESET_AFTER)
        {
            *state = State::default();
            return None;
        }
        state
            .blocked_until
            .and_then(|until| until.checked_duration_since(now))
            .filter(|remaining| !remaining.is_zero())
    }

    /// 记录一次失败；达到阈值时返回本次触发的退避时长。
    pub fn record_failure(&self, now: Instant) -> Option<Duration> {
        let mut state = self.lock();
        if state
            .last_failure
            .is_some_and(|last| elapsed(now, last) >= RESET_AFTER)
        {
            *state = State::default();
        }
        state.failures = state.failures.saturating_add(1);
        state.last_failure = Some(now);
        if state.failures < FAILURES_BEFORE_DELAY {
            return None;
        }

        let exponent = (state.failures - FAILURES_BEFORE_DELAY).min(6);
        let delay = (BASE_DELAY * (1u32 << exponent)).min(MAX_DELAY);
        state.blocked_until = Some(now + delay);
        Some(delay)
    }

    /// 登录成功，清空失败计数与退避。
    pub fn record_success(&self) {
        *self.lock() = State::default();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn elapsed(now: Instant, earlier: Instant) -> Duration {
    now.checked_duration_since(earlier).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_after_repeated_failures() {
        let throttle = LoginThrottle::new();
        let now = Instant::now();
        assert!(throttle.record_failure(now).is_none());
        assert!(throttle.record_failure(now).is_none());
        assert_eq!(throttle.record_failure(now), Some(Duration::from_secs(1)));
        assert!(throttle.retry_after(now).is_some());
        assert!(throttle.retry_after(now + Duration::from_secs(2)).is_none());
    }

    #[test]
    fn success_clears_the_throttle() {
        let throttle = LoginThrottle::new();
        let now = Instant::now();
        for _ in 0..3 {
            throttle.record_failure(now);
        }
        assert!(throttle.retry_after(now).is_some());
        throttle.record_success();
        assert!(throttle.retry_after(now).is_none());
        assert!(throttle.record_failure(now).is_none());
    }

    #[test]
    fn stale_failures_are_forgotten() {
        let throttle = LoginThrottle::new();
        let now = Instant::now();
        for _ in 0..3 {
            throttle.record_failure(now);
        }
        let later = now + RESET_AFTER;
        assert!(throttle.retry_after(later).is_none());
        assert!(throttle.record_failure(later).is_none());
    }
}
