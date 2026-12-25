# resp-core

Zero-dependency `#![no_std]` + `alloc`, `#![forbid(unsafe_code)]` Redis / Valkey RESP2 & RESP3 incremental streaming codec and sans-IO pipeline state machine.

## Modules

- **`value`**: Complete RESP2 + RESP3 value model (`SimpleString`, `SimpleError`, `Integer`, `BulkString`, `Null`, `Array`, `Boolean`, `Double`, `BigNumber`, `BulkError`, `VerbatimString`, `Map`, `Set`, `Push`).
- **`codec`**: Streaming byte-fragmentation-safe `RespDecoder` with strict `RespLimits` (max buffer, bulk size, aggregate length, and recursion depth), plus canonical RESP2/RESP3 `encode_value` and `encode_command`.
- **`pipeline`**: Sans-IO `RespPipeline` tracking ordered in-flight command replies interleaved with RESP3 `Push` frames and RESP2 Pub/Sub notifications, plus command helpers (`HELLO 3`, `AUTH`, `PING`, `GET`, `SET`, `DEL`, `INCR`, `HGET`, `HSET`, `PUBLISH`, `SUBSCRIBE`).

## License

Dual-licensed under `Apache-2.0 OR MIT`.
