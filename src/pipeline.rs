//! Sans-IO RESP2/RESP3 client command pipeline state machine.
//!
//! Correlates ordered in-flight command IDs against replies while cleanly
//! routing out-of-band RESP3 `Push` frames and RESP2 Pub/Sub messages without
//! desynchronizing the command pipeline.

use alloc::{collections::VecDeque, string::ToString, vec::Vec};

use crate::{
    codec::{RespDecoder, RespError, RespLimits, encode_command},
    value::RespValue,
};

/// Decoded event emitted by [`RespPipeline::poll_event`].
#[derive(Clone, Debug, PartialEq)]
pub enum RespEvent {
    /// Reply corresponding to the oldest in-flight pipelined command (`id`).
    Reply {
        /// Monotonic request ID returned when the command was queued.
        id: u64,
        /// Decoded RESP reply value.
        value: RespValue,
    },
    /// Out-of-band RESP3 `Push` frame or RESP2 Pub/Sub message (`message`/`pmessage`).
    Push(Vec<RespValue>),
    /// Unsolicited non-push reply received when no command was in flight.
    Unsolicited(RespValue),
}

/// Sans-IO Redis/Valkey client pipeline and framing state machine.
#[derive(Clone, Debug)]
pub struct RespPipeline {
    decoder: RespDecoder,
    outbound: Vec<u8>,
    inflight: VecDeque<u64>,
    next_id: u64,
}

impl Default for RespPipeline {
    fn default() -> Self {
        Self::new(RespLimits::default())
    }
}

impl RespPipeline {
    /// Creates an empty [`RespPipeline`] with `limits`.
    #[must_use]
    pub const fn new(limits: RespLimits) -> Self {
        Self {
            decoder: RespDecoder::new(limits),
            outbound: Vec::new(),
            inflight: VecDeque::new(),
            next_id: 1,
        }
    }

    /// Number of commands awaiting a reply on the wire.
    #[inline]
    #[must_use]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    /// Returns outbound encoded wire bytes waiting to be flushed to the socket.
    #[inline]
    #[must_use]
    pub fn outbound_bytes(&self) -> &[u8] {
        &self.outbound
    }

    /// Advances the outbound buffer by `written` bytes after a socket write.
    pub fn consume_outbound(&mut self, written: usize) {
        let n = written.min(self.outbound.len());
        self.outbound.drain(..n);
    }

    /// Feeds incoming bytes read from the socket into the RESP decoder.
    pub fn feed_inbound(&mut self, bytes: &[u8]) -> Result<(), RespError> {
        self.decoder.feed(bytes)
    }

    /// Queues an arbitrary raw command and returns its monotonic request ID.
    pub fn queue_command<'a, I>(&mut self, args: I) -> u64
    where
        I: IntoIterator<Item = &'a [u8]>,
        I::IntoIter: ExactSizeIterator,
    {
        encode_command(args, &mut self.outbound);
        let id = self.next_id;
        self.next_id = id.wrapping_add(1).max(1);
        self.inflight.push_back(id);
        id
    }

    /// Queues `HELLO 3` (with optional `AUTH username password` and `SETNAME`).
    pub fn hello3(&mut self, auth: Option<(&str, &str)>, client_name: Option<&str>) -> u64 {
        let mut args: Vec<&[u8]> = Vec::with_capacity(7);
        args.push(b"HELLO");
        args.push(b"3");
        if let Some((user, pass)) = auth {
            args.push(b"AUTH");
            args.push(user.as_bytes());
            args.push(pass.as_bytes());
        }
        if let Some(name) = client_name {
            args.push(b"SETNAME");
            args.push(name.as_bytes());
        }
        self.queue_command(args)
    }

    /// Queues `AUTH [username] password`.
    pub fn auth(&mut self, username: Option<&str>, password: &str) -> u64 {
        match username {
            Some(u) => self.queue_command([b"AUTH".as_slice(), u.as_bytes(), password.as_bytes()]),
            None => self.queue_command([b"AUTH".as_slice(), password.as_bytes()]),
        }
    }

    /// Queues `PING [message]`.
    pub fn ping(&mut self, message: Option<&[u8]>) -> u64 {
        match message {
            Some(m) => self.queue_command([b"PING".as_slice(), m]),
            None => self.queue_command([b"PING".as_slice()]),
        }
    }

    /// Queues `GET key`.
    pub fn get(&mut self, key: &[u8]) -> u64 {
        self.queue_command([b"GET".as_slice(), key])
    }

    /// Queues `SET key value` with optional millisecond TTL (`PX`).
    pub fn set(&mut self, key: &[u8], value: &[u8], ttl_ms: Option<u64>) -> u64 {
        match ttl_ms {
            Some(ms) => {
                let ms_str = ms.to_string();
                self.queue_command([
                    b"SET".as_slice(),
                    key,
                    value,
                    b"PX".as_slice(),
                    ms_str.as_bytes(),
                ])
            }
            None => self.queue_command([b"SET".as_slice(), key, value]),
        }
    }

    /// Queues `DEL key`.
    pub fn del(&mut self, key: &[u8]) -> u64 {
        self.queue_command([b"DEL".as_slice(), key])
    }

    /// Queues `INCR key`.
    pub fn incr(&mut self, key: &[u8]) -> u64 {
        self.queue_command([b"INCR".as_slice(), key])
    }

    /// Queues `HGET key field`.
    pub fn hget(&mut self, key: &[u8], field: &[u8]) -> u64 {
        self.queue_command([b"HGET".as_slice(), key, field])
    }

    /// Queues `HSET key field value`.
    pub fn hset(&mut self, key: &[u8], field: &[u8], value: &[u8]) -> u64 {
        self.queue_command([b"HSET".as_slice(), key, field, value])
    }

    /// Queues `PUBLISH channel payload`.
    pub fn publish(&mut self, channel: &[u8], payload: &[u8]) -> u64 {
        self.queue_command([b"PUBLISH".as_slice(), channel, payload])
    }

    /// Queues `SUBSCRIBE channel`.
    pub fn subscribe(&mut self, channel: &[u8]) -> u64 {
        self.queue_command([b"SUBSCRIBE".as_slice(), channel])
    }

    /// Polls the next decoded [`RespEvent`] from buffered inbound bytes.
    pub fn poll_event(&mut self) -> Result<Option<RespEvent>, RespError> {
        let Some(val) = self.decoder.try_decode()? else {
            return Ok(None);
        };
        if let RespValue::Push(items) = val {
            return Ok(Some(RespEvent::Push(items)));
        }
        if is_resp2_pubsub_push(&val)
            && let RespValue::Array(items) = val
        {
            return Ok(Some(RespEvent::Push(items)));
        }
        match self.inflight.pop_front() {
            Some(id) => Ok(Some(RespEvent::Reply { id, value: val })),
            None => Ok(Some(RespEvent::Unsolicited(val))),
        }
    }
}

fn is_resp2_pubsub_push(val: &RespValue) -> bool {
    let RespValue::Array(items) = val else {
        return false;
    };
    let Some(first) = items.first().and_then(RespValue::as_bytes) else {
        return false;
    };
    matches!(first, b"message" | b"pmessage" | b"smessage")
}
