//! Incremental streaming RESP2 / RESP3 decoder and canonical encoder.

use alloc::{format, string::ToString, vec::Vec};
use core::fmt;

use crate::value::RespValue;

/// Default maximum buffered bytes in [`RespDecoder`] (16 MiB).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Default maximum length of a single bulk string/error/verbatim payload (8 MiB).
pub const DEFAULT_MAX_BULK_BYTES: usize = 8 * 1024 * 1024;

/// Default maximum element count for an array, map, set, or push frame.
pub const DEFAULT_MAX_AGGREGATE_LEN: usize = 65_536;

/// Default maximum nesting depth protecting against stack exhaustion.
pub const DEFAULT_MAX_DEPTH: usize = 32;

/// Resource limits enforced by [`RespDecoder`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RespLimits {
    /// Maximum total buffered bytes accepted in [`RespDecoder::feed`].
    pub max_frame_bytes: usize,
    /// Maximum length of a single bulk payload (`$`, `!`, `=`).
    pub max_bulk_bytes: usize,
    /// Maximum number of entries in an aggregate (`*`, `%`, `~`, `>`).
    pub max_aggregate_len: usize,
    /// Maximum aggregate nesting depth.
    pub max_depth: usize,
}

impl Default for RespLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_bulk_bytes: DEFAULT_MAX_BULK_BYTES,
            max_aggregate_len: DEFAULT_MAX_AGGREGATE_LEN,
            max_depth: DEFAULT_MAX_DEPTH,
        }
    }
}

/// Errors returned while decoding RESP2/RESP3 frames.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RespError {
    /// Unrecognized RESP type prefix byte.
    UnknownPrefix(u8),
    /// Invalid UTF-8 in a text-only RESP frame (`+`, `-`, `(`, `=`, etc.).
    InvalidUtf8,
    /// Invalid integer, boolean, length, or double syntax.
    InvalidNumber,
    /// Bulk string / verbatim string missing trailing `\r\n` or `enc3:` delimiter.
    InvalidSyntax,
    /// Buffered bytes, bulk payload, or aggregate count exceeded [`RespLimits`].
    LimitExceeded,
    /// Aggregate nesting depth exceeded [`RespLimits::max_depth`].
    DepthExceeded,
}

impl fmt::Display for RespError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownPrefix(b) => write!(f, "unknown RESP prefix byte {b:#04x}"),
            Self::InvalidUtf8 => write!(f, "invalid UTF-8 in RESP frame"),
            Self::InvalidNumber => write!(f, "invalid number/length in RESP frame"),
            Self::InvalidSyntax => write!(f, "malformed RESP frame syntax"),
            Self::LimitExceeded => write!(f, "RESP frame exceeded configured size/length limit"),
            Self::DepthExceeded => write!(f, "RESP aggregate nesting depth exceeded limit"),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for RespError {}

/// Incremental streaming RESP2/RESP3 frame decoder.
#[derive(Clone, Debug)]
pub struct RespDecoder {
    limits: RespLimits,
    buf: Vec<u8>,
    read_pos: usize,
}

impl Default for RespDecoder {
    fn default() -> Self {
        Self::new(RespLimits::default())
    }
}

impl RespDecoder {
    /// Creates an empty [`RespDecoder`] enforcing `limits`.
    #[must_use]
    pub const fn new(limits: RespLimits) -> Self {
        Self {
            limits,
            buf: Vec::new(),
            read_pos: 0,
        }
    }

    /// Returns the number of unconsumed bytes currently buffered.
    #[inline]
    #[must_use]
    pub fn buffered_len(&self) -> usize {
        self.buf.len().saturating_sub(self.read_pos)
    }

    /// Clears all buffered input bytes.
    pub fn clear(&mut self) {
        self.buf.clear();
        self.read_pos = 0;
    }

    /// Appends incoming wire bytes, enforcing [`RespLimits::max_frame_bytes`].
    pub fn feed(&mut self, bytes: &[u8]) -> Result<(), RespError> {
        self.compact_if_needed();
        if self.buffered_len().saturating_add(bytes.len()) > self.limits.max_frame_bytes {
            return Err(RespError::LimitExceeded);
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    /// Attempts to decode the next complete [`RespValue`].
    ///
    /// Returns `Ok(None)` without consuming bytes when more data is required.
    pub fn try_decode(&mut self) -> Result<Option<RespValue>, RespError> {
        let slice = &self.buf[self.read_pos..];
        if slice.is_empty() {
            return Ok(None);
        }
        match parse_value(slice, &self.limits, 0)? {
            Some((val, consumed)) => {
                self.read_pos = self.read_pos.saturating_add(consumed);
                if self.read_pos == self.buf.len() {
                    self.buf.clear();
                    self.read_pos = 0;
                } else {
                    self.compact_if_needed();
                }
                Ok(Some(val))
            }
            None => Ok(None),
        }
    }

    fn compact_if_needed(&mut self) {
        if self.read_pos > 0 && (self.read_pos >= 4096 || self.read_pos * 2 >= self.buf.len()) {
            self.buf.drain(..self.read_pos);
            self.read_pos = 0;
        }
    }
}

fn find_crlf(data: &[u8]) -> Option<usize> {
    if data.len() < 2 {
        return None;
    }
    (0..data.len() - 1).find(|&i| data[i] == b'\r' && data[i + 1] == b'\n')
}

fn parse_line(data: &[u8]) -> Option<(&[u8], usize)> {
    let idx = find_crlf(data)?;
    Some((&data[..idx], idx + 2))
}

fn parse_i64_ascii(bytes: &[u8]) -> Result<i64, RespError> {
    let s = core::str::from_utf8(bytes).map_err(|_| RespError::InvalidNumber)?;
    s.parse::<i64>().map_err(|_| RespError::InvalidNumber)
}

fn parse_value(
    data: &[u8],
    limits: &RespLimits,
    depth: usize,
) -> Result<Option<(RespValue, usize)>, RespError> {
    if data.is_empty() {
        return Ok(None);
    }
    let prefix = data[0];
    let rest = &data[1..];
    match prefix {
        b'+' => {
            let Some((line, consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let s = core::str::from_utf8(line)
                .map_err(|_| RespError::InvalidUtf8)?
                .to_string();
            Ok(Some((RespValue::SimpleString(s), 1 + consumed)))
        }
        b'-' => {
            let Some((line, consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let s = core::str::from_utf8(line)
                .map_err(|_| RespError::InvalidUtf8)?
                .to_string();
            Ok(Some((RespValue::SimpleError(s), 1 + consumed)))
        }
        b':' => {
            let Some((line, consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let n = parse_i64_ascii(line)?;
            Ok(Some((RespValue::Integer(n), 1 + consumed)))
        }
        b'_' => {
            let Some((line, consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            if !line.is_empty() {
                return Err(RespError::InvalidSyntax);
            }
            Ok(Some((RespValue::Null, 1 + consumed)))
        }
        b'#' => {
            let Some((line, consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let b = match line {
                b"t" => true,
                b"f" => false,
                _ => return Err(RespError::InvalidNumber),
            };
            Ok(Some((RespValue::Boolean(b), 1 + consumed)))
        }
        b',' => {
            let Some((line, consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let s = core::str::from_utf8(line).map_err(|_| RespError::InvalidNumber)?;
            let v = match s {
                "inf" => f64::INFINITY,
                "-inf" => f64::NEG_INFINITY,
                "nan" => f64::NAN,
                other => other.parse::<f64>().map_err(|_| RespError::InvalidNumber)?,
            };
            Ok(Some((RespValue::Double(v), 1 + consumed)))
        }
        b'(' => {
            let Some((line, consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let s = core::str::from_utf8(line).map_err(|_| RespError::InvalidUtf8)?;
            if s.is_empty() {
                return Err(RespError::InvalidNumber);
            }
            let digits = s.strip_prefix('-').or_else(|| s.strip_prefix('+')).unwrap_or(s);
            if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
                return Err(RespError::InvalidNumber);
            }
            Ok(Some((RespValue::BigNumber(s.to_string()), 1 + consumed)))
        }
        b'$' | b'!' | b'=' => {
            let Some((line, line_consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let len_i = parse_i64_ascii(line)?;
            if prefix == b'$' && len_i == -1 {
                return Ok(Some((RespValue::Null, 1 + line_consumed)));
            }
            if len_i < 0 {
                return Err(RespError::InvalidNumber);
            }
            let len = usize::try_from(len_i).map_err(|_| RespError::LimitExceeded)?;
            if len > limits.max_bulk_bytes {
                return Err(RespError::LimitExceeded);
            }
            let payload_start = 1 + line_consumed;
            let total = payload_start
                .checked_add(len)
                .and_then(|v| v.checked_add(2))
                .ok_or(RespError::LimitExceeded)?;
            if data.len() < total {
                return Ok(None);
            }
            if &data[payload_start + len..total] != b"\r\n" {
                return Err(RespError::InvalidSyntax);
            }
            let payload = &data[payload_start..payload_start + len];
            let val = match prefix {
                b'$' => RespValue::BulkString(payload.to_vec()),
                b'!' => RespValue::BulkError(payload.to_vec()),
                b'=' => {
                    if payload.len() < 4 || payload[3] != b':' {
                        return Err(RespError::InvalidSyntax);
                    }
                    let encoding = [payload[0], payload[1], payload[2]];
                    RespValue::VerbatimString {
                        encoding,
                        data: payload[4..].to_vec(),
                    }
                }
                _ => unreachable!(),
            };
            Ok(Some((val, total)))
        }
        b'*' | b'~' | b'>' => {
            if depth >= limits.max_depth {
                return Err(RespError::DepthExceeded);
            }
            let Some((line, line_consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let count_i = parse_i64_ascii(line)?;
            if prefix == b'*' && count_i == -1 {
                return Ok(Some((RespValue::Null, 1 + line_consumed)));
            }
            if count_i < 0 {
                return Err(RespError::InvalidNumber);
            }
            let count = usize::try_from(count_i).map_err(|_| RespError::LimitExceeded)?;
            if count > limits.max_aggregate_len {
                return Err(RespError::LimitExceeded);
            }
            let mut offset = 1 + line_consumed;
            let mut items = Vec::with_capacity(count.min(64));
            for _ in 0..count {
                let Some((item, used)) = parse_value(&data[offset..], limits, depth + 1)? else {
                    return Ok(None);
                };
                offset = offset.saturating_add(used);
                items.push(item);
            }
            let val = match prefix {
                b'*' => RespValue::Array(items),
                b'~' => RespValue::Set(items),
                b'>' => RespValue::Push(items),
                _ => unreachable!(),
            };
            Ok(Some((val, offset)))
        }
        b'%' => {
            if depth >= limits.max_depth {
                return Err(RespError::DepthExceeded);
            }
            let Some((line, line_consumed)) = parse_line(rest) else {
                return Ok(None);
            };
            let pairs_i = parse_i64_ascii(line)?;
            if pairs_i < 0 {
                return Err(RespError::InvalidNumber);
            }
            let pairs = usize::try_from(pairs_i).map_err(|_| RespError::LimitExceeded)?;
            if pairs > limits.max_aggregate_len {
                return Err(RespError::LimitExceeded);
            }
            let mut offset = 1 + line_consumed;
            let mut entries = Vec::with_capacity(pairs.min(64));
            for _ in 0..pairs {
                let Some((k, k_used)) = parse_value(&data[offset..], limits, depth + 1)? else {
                    return Ok(None);
                };
                offset = offset.saturating_add(k_used);
                let Some((v, v_used)) = parse_value(&data[offset..], limits, depth + 1)? else {
                    return Ok(None);
                };
                offset = offset.saturating_add(v_used);
                entries.push((k, v));
            }
            Ok(Some((RespValue::Map(entries), offset)))
        }
        other => Err(RespError::UnknownPrefix(other)),
    }
}

/// Encodes a RESP2/RESP3 [`RespValue`] onto `out`.
pub fn encode_value(val: &RespValue, out: &mut Vec<u8>) {
    match val {
        RespValue::SimpleString(s) => {
            out.push(b'+');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::SimpleError(s) => {
            out.push(b'-');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Integer(n) => {
            out.push(b':');
            out.extend_from_slice(n.to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::BulkString(b) => {
            out.push(b'$');
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(b);
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Null => {
            out.extend_from_slice(b"_\r\n");
        }
        RespValue::Array(items) => {
            out.push(b'*');
            out.extend_from_slice(items.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for item in items {
                encode_value(item, out);
            }
        }
        RespValue::Boolean(b) => {
            out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" });
        }
        RespValue::Double(v) => {
            out.push(b',');
            if v.is_nan() {
                out.extend_from_slice(b"nan");
            } else if *v == f64::INFINITY {
                out.extend_from_slice(b"inf");
            } else if *v == f64::NEG_INFINITY {
                out.extend_from_slice(b"-inf");
            } else {
                out.extend_from_slice(format!("{v}").as_bytes());
            }
            out.extend_from_slice(b"\r\n");
        }
        RespValue::BigNumber(s) => {
            out.push(b'(');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::BulkError(b) => {
            out.push(b'!');
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(b);
            out.extend_from_slice(b"\r\n");
        }
        RespValue::VerbatimString { encoding, data } => {
            out.push(b'=');
            out.extend_from_slice((data.len() + 4).to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(encoding);
            out.push(b':');
            out.extend_from_slice(data);
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Map(entries) => {
            out.push(b'%');
            out.extend_from_slice(entries.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for (k, v) in entries {
                encode_value(k, out);
                encode_value(v, out);
            }
        }
        RespValue::Set(items) => {
            out.push(b'~');
            out.extend_from_slice(items.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for item in items {
                encode_value(item, out);
            }
        }
        RespValue::Push(items) => {
            out.push(b'>');
            out.extend_from_slice(items.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for item in items {
                encode_value(item, out);
            }
        }
    }
}

/// Encodes a Redis/Valkey command as a canonical multibulk array (`*<argc>\r\n...`).
pub fn encode_command<'a, I>(args: I, out: &mut Vec<u8>)
where
    I: IntoIterator<Item = &'a [u8]>,
    I::IntoIter: ExactSizeIterator,
{
    let iter = args.into_iter();
    out.push(b'*');
    out.extend_from_slice(iter.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for arg in iter {
        out.push(b'$');
        out.extend_from_slice(arg.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
}
