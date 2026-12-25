//! Complete RESP2 and RESP3 value types.

use alloc::{string::String, vec::Vec};

/// A decoded RESP2 or RESP3 protocol value.
#[derive(Clone, Debug, PartialEq)]
pub enum RespValue {
    /// RESP2/3 Simple String (`+<str>\r\n`).
    SimpleString(String),
    /// RESP2/3 Simple Error (`-<msg>\r\n`).
    SimpleError(String),
    /// RESP2/3 Signed 64-bit Integer (`:<i64>\r\n`).
    Integer(i64),
    /// RESP2/3 Binary-safe Bulk String (`$<len>\r\n<bytes>\r\n`).
    BulkString(Vec<u8>),
    /// RESP2 (`$-1\r\n`, `*-1\r\n`) or RESP3 (`_\r\n`) Null.
    Null,
    /// RESP2/3 Array (`*<len>\r\n...`).
    Array(Vec<RespValue>),
    /// RESP3 Boolean (`#t\r\n` / `#f\r\n`).
    Boolean(bool),
    /// RESP3 IEEE 754 Double (`,<f64>\r\n`, including `inf`, `-inf`, `nan`).
    Double(f64),
    /// RESP3 Arbitrary-precision Big Number (`(<digits>\r\n`).
    BigNumber(String),
    /// RESP3 Bulk Error (`!<len>\r\n<bytes>\r\n`).
    BulkError(Vec<u8>),
    /// RESP3 Verbatim String (`=<len>\r\n<enc3>:<bytes>\r\n`).
    VerbatimString {
        /// 3-byte format tag (e.g. `*b"txt"` or `*b"mkd"`).
        encoding: [u8; 3],
        /// Payload bytes after `<enc3>:`.
        data: Vec<u8>,
    },
    /// RESP3 Map (`%<pairs>\r\n...`).
    Map(Vec<(RespValue, RespValue)>),
    /// RESP3 Set (`~<len>\r\n...`).
    Set(Vec<RespValue>),
    /// RESP3 Out-of-band Push (`><len>\r\n...`) used for Pub/Sub & client caching.
    Push(Vec<RespValue>),
}

impl RespValue {
    /// Returns `true` if this value is [`RespValue::Null`].
    #[inline]
    #[must_use]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Returns `true` if this value is `+OK`.
    #[inline]
    #[must_use]
    pub fn is_ok(&self) -> bool {
        matches!(self, Self::SimpleString(s) if s == "OK")
    }

    /// Returns raw bytes if this value is a `SimpleString`, `BulkString`, or `VerbatimString`.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::SimpleString(s) => Some(s.as_bytes()),
            Self::BulkString(b) => Some(b.as_slice()),
            Self::VerbatimString { data, .. } => Some(data.as_slice()),
            _ => None,
        }
    }

    /// Returns a UTF-8 `&str` view if this value is a valid UTF-8 string or bulk string.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::SimpleString(s) | Self::SimpleError(s) | Self::BigNumber(s) => Some(s.as_str()),
            Self::BulkString(b) | Self::BulkError(b) => core::str::from_utf8(b).ok(),
            Self::VerbatimString { data, .. } => core::str::from_utf8(data).ok(),
            _ => None,
        }
    }

    /// Returns the integer value if this is [`RespValue::Integer`].
    #[inline]
    #[must_use]
    pub const fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(n) => Some(*n),
            _ => None,
        }
    }

    /// Returns the error message if this is a `SimpleError` or `BulkError`.
    #[must_use]
    pub fn as_error(&self) -> Option<&str> {
        match self {
            Self::SimpleError(s) => Some(s.as_str()),
            Self::BulkError(b) => core::str::from_utf8(b).ok(),
            _ => None,
        }
    }
}
