//! Zero-dependency `#![no_std]` + `alloc`, `#![forbid(unsafe_code)]` Redis /
//! Valkey RESP2 and RESP3 streaming codec and sans-IO pipeline state machine.
//!
//! - [`value`]: Complete RESP2 + RESP3 [`RespValue`] tree and accessors.
//! - [`codec`]: Depth- and size-bounded incremental [`RespDecoder`] plus
//!   [`encode_value`] and [`encode_command`].
//! - [`pipeline`]: Sans-IO [`RespPipeline`] separating ordered command replies
//!   from out-of-band RESP3 `Push` and RESP2 Pub/Sub frames.

#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(doc, deny(rustdoc::broken_intra_doc_links))]

extern crate alloc;

#[cfg(test)]
extern crate std;

pub mod codec;
pub mod pipeline;
pub mod value;

pub use crate::{
    codec::{
        DEFAULT_MAX_AGGREGATE_LEN, DEFAULT_MAX_BULK_BYTES, DEFAULT_MAX_DEPTH,
        DEFAULT_MAX_FRAME_BYTES, RespDecoder, RespError, RespLimits, encode_command, encode_value,
    },
    pipeline::{RespEvent, RespPipeline},
    value::RespValue,
};
