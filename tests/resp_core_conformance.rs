use resp_core::{
    RespDecoder, RespError, RespEvent, RespLimits, RespPipeline, RespValue, encode_value,
};

#[test]
fn resp2_and_resp3_roundtrip_under_1_byte_chunk_fragmentation() {
    let values = vec![
        RespValue::SimpleString("OK".into()),
        RespValue::SimpleError("ERR unknown".into()),
        RespValue::Integer(-42),
        RespValue::BulkString(b"hello\r\nworld".to_vec()),
        RespValue::Null,
        RespValue::Boolean(true),
        RespValue::Boolean(false),
        RespValue::Double(3.25),
        RespValue::BigNumber("123456789012345678901234567890".into()),
        RespValue::BulkError(b"SYNTAX invalid".to_vec()),
        RespValue::VerbatimString {
            encoding: *b"txt",
            data: b"plain text".to_vec(),
        },
        RespValue::Map(vec![
            (
                RespValue::BulkString(b"proto".to_vec()),
                RespValue::Integer(3),
            ),
            (
                RespValue::BulkString(b"role".to_vec()),
                RespValue::BulkString(b"master".to_vec()),
            ),
        ]),
        RespValue::Set(vec![RespValue::Integer(1), RespValue::Integer(2)]),
        RespValue::Push(vec![
            RespValue::BulkString(b"message".to_vec()),
            RespValue::BulkString(b"chan".to_vec()),
            RespValue::BulkString(b"tick".to_vec()),
        ]),
    ];

    let mut wire = Vec::new();
    for v in &values {
        encode_value(v, &mut wire);
    }

    // Feed 1 byte at a time to stress streaming chunk boundaries.
    let mut dec = RespDecoder::default();
    let mut decoded = Vec::new();
    for b in &wire {
        dec.feed(&[*b]).unwrap();
        while let Some(v) = dec.try_decode().unwrap() {
            decoded.push(v);
        }
    }
    assert_eq!(decoded, values);
    assert_eq!(dec.buffered_len(), 0);
}

#[test]
fn pipeline_correlates_commands_across_interleaved_resp3_push_frames() {
    let mut pipe = RespPipeline::default();
    let id_hello = pipe.hello3(Some(("default", "secret")), Some("metal-node"));
    let id_set = pipe.set(b"k1", b"v1", Some(5000));
    let id_get = pipe.get(b"k1");
    assert_eq!(pipe.inflight_count(), 3);
    assert!(pipe.outbound_bytes().starts_with(b"*7\r\n$5\r\nHELLO\r\n"));
    let len = pipe.outbound_bytes().len();
    pipe.consume_outbound(len);
    assert!(pipe.outbound_bytes().is_empty());

    // Server sends: HELLO reply, then an out-of-band Push frame, then SET OK, then GET v1.
    pipe.feed_inbound(b"%1\r\n$5\r\nproto\r\n:3\r\n>3\r\n$7\r\nmessage\r\n$4\r\ntick\r\n$2\r\n42\r\n+OK\r\n$2\r\nv1\r\n")
        .unwrap();

    assert!(matches!(
        pipe.poll_event().unwrap(),
        Some(RespEvent::Reply { id, .. }) if id == id_hello
    ));
    assert!(matches!(
        pipe.poll_event().unwrap(),
        Some(RespEvent::Push(ref items)) if items.len() == 3
    ));
    assert!(matches!(
        pipe.poll_event().unwrap(),
        Some(RespEvent::Reply { id, ref value }) if id == id_set && value.is_ok()
    ));
    assert!(matches!(
        pipe.poll_event().unwrap(),
        Some(RespEvent::Reply { id, ref value }) if id == id_get && value.as_bytes() == Some(b"v1")
    ));
    assert_eq!(pipe.inflight_count(), 0);
}

#[test]
fn hostile_depth_size_limits_and_50k_fuzz_never_panic() {
    // Deeply nested array triggers DepthExceeded cleanly instead of stack overflow.
    let mut nested = Vec::new();
    for _ in 0..64 {
        nested.extend_from_slice(b"*1\r\n");
    }
    nested.extend_from_slice(b":1\r\n");
    let mut dec = RespDecoder::new(RespLimits {
        max_depth: 16,
        ..RespLimits::default()
    });
    dec.feed(&nested).unwrap();
    assert_eq!(dec.try_decode(), Err(RespError::DepthExceeded));

    // Hostile giant bulk string rejected cleanly.
    let mut dec2 = RespDecoder::new(RespLimits {
        max_bulk_bytes: 1024,
        ..RespLimits::default()
    });
    dec2.feed(b"$999999999\r\nabc\r\n").unwrap();
    assert_eq!(dec2.try_decode(), Err(RespError::LimitExceeded));

    // 50,000 random hostile payloads never panic.
    let mut state = 0xD1B5_4A32_D192_ED03u64;
    let mut next_u64 = || {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let prefixes = b"+-:$*_#,(!=%~>\r\n0123456789-tf";
    let mut buf = Vec::with_capacity(64);
    for _ in 0..50_000 {
        let len = (next_u64() % 64) as usize;
        buf.clear();
        for _ in 0..len {
            let idx = (next_u64() as usize) % prefixes.len();
            buf.push(prefixes[idx]);
        }
        let mut d = RespDecoder::new(RespLimits {
            max_frame_bytes: 4096,
            max_bulk_bytes: 256,
            max_aggregate_len: 32,
            max_depth: 8,
        });
        if d.feed(&buf).is_ok() {
            let _ = d.try_decode();
        }
    }
}
