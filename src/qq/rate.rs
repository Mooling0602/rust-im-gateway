//! 保守的进程内 QQ 滑动窗口；主动与被动回复共享同一组桶。

use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
    time::Duration,
};

use tokio::time::Instant;

use super::{http::QqError, targets::Target};

const C2C_QPS: usize = 5;
const C2C_QPM: usize = 30;
const GROUP_QPM: usize = 30;
const RECIPIENT_QPM: usize = 20;
const RECIPIENT_DAILY: usize = 900;
const RECIPIENT_SPACING: Duration = Duration::from_secs(3);
const MAX_RECIPIENTS: usize = 1024;

struct RecipientWindow {
    minute: VecDeque<Instant>,
    day: u64,
    daily: usize,
    last_sent: Option<Instant>,
    last_touch: Instant,
}

impl RecipientWindow {
    fn new(now: Instant, day: u64) -> Self {
        Self {
            minute: VecDeque::new(),
            day,
            daily: 0,
            last_sent: None,
            last_touch: now,
        }
    }
}

struct Windows {
    c2c_second: VecDeque<Instant>,
    c2c_minute: VecDeque<Instant>,
    group_minute: VecDeque<Instant>,
    recipients: HashMap<String, RecipientWindow>,
}

impl Windows {
    fn new() -> Self {
        Self {
            c2c_second: VecDeque::new(),
            c2c_minute: VecDeque::new(),
            group_minute: VecDeque::new(),
            recipients: HashMap::new(),
        }
    }
}

/// 无跨进程持久化承诺的 best-effort 配额；重启后清零。
pub struct RateLimiter {
    windows: Mutex<Windows>,
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self {
            windows: Mutex::new(Windows::new()),
        }
    }
}

impl RateLimiter {
    /// 只计算下一可发送时刻，不占用额度。
    pub fn delay(&self, target: &Target) -> Option<Duration> {
        let target = target.clone();
        let mut windows = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        Self::prune(&mut windows, now);
        windows.delay(&target, now)
    }

    /// 原子占用一个额度；有等待时返回 `RateLimited` 且不发送。
    pub fn try_acquire(&self, target: &Target) -> Result<(), QqError> {
        let target = target.clone();
        let mut windows = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        Self::prune(&mut windows, now);
        let day = unix_day(now);
        if windows
            .recipients
            .get(&Windows::key(&target))
            .is_some_and(|window| window.day == day && window.daily >= RECIPIENT_DAILY)
        {
            // 每日额度是明确终态；不能让 dispatcher 每分钟重试直到 TTL 耗尽。
            return Err(QqError::new(
                crate::channel::ChannelErrorKind::Rejected,
                "qq recipient daily quota exhausted",
            ));
        }
        if let Some(delay) = windows.delay(&target, now) {
            return Err(QqError::retryable(delay));
        }
        windows.record(&target, now);
        Ok(())
    }

    fn prune(windows: &mut Windows, now: Instant) {
        prune_before(&mut windows.c2c_second, now - Duration::from_secs(1));
        prune_before(&mut windows.c2c_minute, now - Duration::from_secs(60));
        prune_before(&mut windows.group_minute, now - Duration::from_secs(60));
        let day = unix_day(now);
        windows.recipients.retain(|_, window| {
            window
                .minute
                .retain(|instant| *instant > now - Duration::from_secs(60));
            if window.day != day {
                window.day = day;
                window.daily = 0;
            }
            now.duration_since(window.last_touch) < Duration::from_secs(24 * 60 * 60)
        });
        if windows.recipients.len() > MAX_RECIPIENTS {
            let mut entries: Vec<_> = windows
                .recipients
                .iter()
                .map(|(key, value)| (value.last_touch, key.clone()))
                .collect();
            entries.sort_unstable();
            let remove = entries.len() - MAX_RECIPIENTS;
            for (_, key) in entries.into_iter().take(remove) {
                windows.recipients.remove(&key);
            }
        }
    }
}

impl Windows {
    fn key(target: &Target) -> String {
        match target {
            Target::C2c(openid) => format!("c2c:{openid}"),
            Target::Group(openid) => format!("group:{openid}"),
        }
    }

    fn delay(&mut self, target: &Target, now: Instant) -> Option<Duration> {
        let mut delays = Vec::with_capacity(5);
        if !target.is_group() {
            push_window_delay(
                &mut delays,
                &self.c2c_second,
                C2C_QPS,
                now,
                Duration::from_secs(1),
            );
            push_window_delay(
                &mut delays,
                &self.c2c_minute,
                C2C_QPM,
                now,
                Duration::from_secs(60),
            );
        } else {
            push_window_delay(
                &mut delays,
                &self.group_minute,
                GROUP_QPM,
                now,
                Duration::from_secs(60),
            );
        }
        let day = unix_day(now);
        let window = self
            .recipients
            .entry(Self::key(target))
            .or_insert_with(|| RecipientWindow::new(now, day));
        if let Some(last) = window.last_sent {
            push_instant_delay(&mut delays, last + RECIPIENT_SPACING, now);
        }
        push_window_delay(
            &mut delays,
            &window.minute,
            RECIPIENT_QPM,
            now,
            Duration::from_secs(60),
        );
        delays.into_iter().max()
    }

    fn record(&mut self, target: &Target, now: Instant) {
        if target.is_group() {
            self.group_minute.push_back(now);
        } else {
            self.c2c_second.push_back(now);
            self.c2c_minute.push_back(now);
        }
        let day = unix_day(now);
        let window = self
            .recipients
            .entry(Self::key(target))
            .or_insert_with(|| RecipientWindow::new(now, day));
        window.minute.push_back(now);
        window.last_sent = Some(now);
        window.last_touch = now;
        if window.day != day {
            window.day = day;
            window.daily = 0;
        }
        window.daily = window.daily.saturating_add(1);
    }
}

fn prune_before(window: &mut VecDeque<Instant>, cutoff: Instant) {
    while window.front().is_some_and(|instant| *instant <= cutoff) {
        window.pop_front();
    }
}

fn push_window_delay(
    delays: &mut Vec<Duration>,
    window: &VecDeque<Instant>,
    limit: usize,
    now: Instant,
    period: Duration,
) {
    if window.len() >= limit
        && let Some(oldest) = window.front()
    {
        push_instant_delay(delays, *oldest + period, now);
    }
}

fn push_instant_delay(delays: &mut Vec<Duration>, ready_at: Instant, now: Instant) {
    if ready_at > now {
        delays.push(ready_at - now);
    }
}

fn unix_day(instant: Instant) -> u64 {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    // 日计数只需按 UTC 日期翻转；用墙上时钟读取日期，不参与发送间隔判断。
    let _ = instant;
    u64::try_from(millis / 86_400_000).unwrap_or(u64::MAX)
}

impl QqError {
    pub(crate) fn retryable(delay: Duration) -> Self {
        QqError::rate_limited(Some(delay.min(Duration::from_secs(60))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recipient_spacing_is_shared_by_active_and_passive_sends() {
        let limiter = RateLimiter::default();
        let target = Target::C2c("user".into());
        assert!(limiter.try_acquire(&target).is_ok());
        assert!(limiter.delay(&target).is_some());
        assert!(limiter.try_acquire(&target).is_err());
    }

    #[test]
    fn group_and_c2c_use_separate_global_windows() {
        let limiter = RateLimiter::default();
        for _ in 0..C2C_QPS {
            assert!(
                limiter
                    .try_acquire(&Target::C2c(format!("user-{}", uuid::Uuid::now_v7())))
                    .is_ok()
            );
        }
        assert!(limiter.delay(&Target::C2c("new-user".into())).is_some());
        assert!(limiter.try_acquire(&Target::Group("group".into())).is_ok());
    }

    #[test]
    fn daily_quota_is_terminal_instead_of_an_unbounded_retry_window() {
        let limiter = RateLimiter::default();
        let target = Target::C2c("daily-user".to_owned());
        let now = Instant::now();
        {
            let mut windows = limiter.windows.lock().unwrap();
            let mut window = RecipientWindow::new(now, unix_day(now));
            window.daily = RECIPIENT_DAILY;
            windows.recipients.insert(Windows::key(&target), window);
        }
        let error = limiter.try_acquire(&target).expect_err("daily quota");
        assert_eq!(error.kind, crate::channel::ChannelErrorKind::Rejected);
    }
}
