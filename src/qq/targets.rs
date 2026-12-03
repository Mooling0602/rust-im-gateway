//! QQ openid 目标解析与 RFC 3986 单段编码。

use crate::channel::ChannelErrorKind;

use super::http::QqError;

/// 已校验的 QQ 主动/被动消息目标。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    C2c(String),
    Group(String),
}

impl Target {
    pub fn openid(&self) -> &str {
        match self {
            Self::C2c(openid) | Self::Group(openid) => openid,
        }
    }

    pub fn is_group(&self) -> bool {
        matches!(self, Self::Group(_))
    }
}

/// 精确解析 `c2c:<openid>` 或 `group:<openid>`。
pub fn parse_target(value: &str) -> Result<Target, QqError> {
    let (kind, openid) = value
        .split_once(':')
        .ok_or_else(|| QqError::bare(ChannelErrorKind::InvalidRequest))?;
    validate_openid(openid)?;
    match kind {
        "c2c" => Ok(Target::C2c(openid.to_owned())),
        "group" => Ok(Target::Group(openid.to_owned())),
        _ => Err(QqError::bare(ChannelErrorKind::InvalidRequest)),
    }
}

/// 只编码一个 URL 路径段；保留 RFC 3986 非保留字符。
pub fn encode_target_segment(openid: &str) -> Result<String, QqError> {
    validate_openid(openid)?;
    let mut encoded = String::with_capacity(openid.len());
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for byte in openid.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    Ok(encoded)
}

/// openid 长度按 UTF-8 字节计算，拒绝可改变路径结构的字符。
pub fn validate_openid(openid: &str) -> Result<(), QqError> {
    if openid.is_empty()
        || openid.len() > 256
        || openid == "."
        || openid == ".."
        || openid.chars().any(|ch| {
            ch.is_whitespace()
                || ch.is_control()
                || matches!(ch, ':' | '/' | '\\' | '?' | '#' | '%')
        })
    {
        return Err(QqError::bare(ChannelErrorKind::InvalidRequest));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_parsing_is_exact() {
        assert_eq!(
            parse_target("c2c:用户").unwrap(),
            Target::C2c("用户".into())
        );
        assert_eq!(
            parse_target("group:abc").unwrap(),
            Target::Group("abc".into())
        );
        for invalid in [
            "C2C:abc",
            "c2c:",
            "c2c:a:b",
            "c2c:.",
            "c2c:..",
            "c2c:a b",
            "c2c:a/b",
            "c2c:a%b",
            "group:a?b",
        ] {
            assert!(parse_target(invalid).is_err(), "accepted {invalid}");
        }
    }

    #[test]
    fn path_encoding_never_normalizes_the_input() {
        assert_eq!(encode_target_segment("a-b_c.~").unwrap(), "a-b_c.~");
        assert_eq!(encode_target_segment("用户").unwrap(), "%E7%94%A8%E6%88%B7");
        assert!(encode_target_segment("../x").is_err());
    }
}
