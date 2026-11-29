use time::macros::format_description;

/// 当前 Unix 毫秒时间戳。
pub fn now_ms() -> i64 {
    let now = time::OffsetDateTime::now_utc();
    (now.unix_timestamp_nanos() / 1_000_000) as i64
}

/// 把 Unix 毫秒时间戳格式化为可读字符串；非法值返回 `-`。
pub fn format_ms(ms: i64) -> String {
    match time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000) {
        Ok(value) => value
            .format(format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second] UTC"
            ))
            .unwrap_or_else(|_| "-".to_owned()),
        Err(_) => "-".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_as_explicit_utc() {
        assert_eq!(format_ms(0), "1970-01-01 00:00:00 UTC");
    }
}
