use personal_agent_pi_ai::{SseDecoder, SseError, SseEvent};

fn push_all(decoder: &mut SseDecoder, bytes: &[u8]) -> Vec<SseEvent> {
    let mut events = Vec::new();
    for byte in bytes {
        events.extend(decoder.push(&[*byte]).unwrap());
    }
    events
}

#[test]
fn multibyte_utf8_and_crlf_split_at_every_byte() {
    let payload = "data: 你好，世界 😀 naïve — done\r\n\r\nevent: next\r\ndata: 第二行 🚀\r\n\r\n";
    let mut decoder = SseDecoder::new();
    let events = push_all(&mut decoder, payload.as_bytes());
    assert_eq!(
        events,
        vec![
            SseEvent {
                event: None,
                data: "你好，世界 😀 naïve — done".to_owned()
            },
            SseEvent {
                event: Some("next".to_owned()),
                data: "第二行 🚀".to_owned()
            },
        ]
    );
    decoder.finish();
    assert!(decoder.push(b"data: after-finish\n\n").unwrap().len() == 1);
}

#[test]
fn comments_blank_lines_unknown_fields_and_multiline_data() {
    let payload = concat!(
        ": keepalive\r\n\r\n",
        "event: delta\r\n",
        "data: first line\r\n",
        "data: second line\r\n",
        ": inline comment ignored\r\n",
        "id: 42\r\n",
        "retry: 500\r\n",
        "unknown: value\r\n",
        "\r\n",
        ": another comment\n\n",
        "data:no-space-after-colon\n\n",
        "data:  one leading space kept\n\n",
        "data: {\"nested\":\":\",\"x\":1}\n\n",
    );
    let mut decoder = SseDecoder::new();
    let events = decoder.push(payload.as_bytes()).unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(
        events[0],
        SseEvent {
            event: Some("delta".to_owned()),
            data: "first line\nsecond line".to_owned()
        }
    );
    assert_eq!(
        events[1],
        SseEvent {
            event: None,
            data: "no-space-after-colon".to_owned()
        }
    );
    assert_eq!(
        events[2],
        SseEvent {
            event: None,
            data: " one leading space kept".to_owned()
        }
    );
    assert_eq!(
        events[3],
        SseEvent {
            event: None,
            data: "{\"nested\":\":\",\"x\":1}".to_owned()
        }
    );
    // Comments/empty/field-only blocks never dispatch.
    assert_eq!(decoder.push(b": only comment\n\n").unwrap(), vec![]);
    assert_eq!(decoder.push(b"\n\n\n").unwrap(), vec![]);
    assert_eq!(decoder.push(b"event: lonely\n\n").unwrap(), vec![]);
}

#[test]
fn crlf_lf_and_cr_line_endings_and_done_marker() {
    let payload = "data: a\r\n\r\ndata: b\n\ndata: c\r\rdata: [DONE]\r\n\r\n";
    let mut decoder = SseDecoder::new();
    let events = decoder.push(payload.as_bytes()).unwrap();
    let data: Vec<&str> = events.iter().map(|e| e.data.as_str()).collect();
    assert_eq!(data, vec!["a", "b", "c", "[DONE]"]);
}

#[test]
fn frames_split_across_arbitrary_chunk_boundaries() {
    let payload = "event: message_start\r\ndata: {\"text\":\"é😀\"}\r\n\r\ndata: second\r\n\r\n";
    let bytes = payload.as_bytes();
    for split in 0..bytes.len() {
        let mut decoder = SseDecoder::new();
        let mut events = decoder.push(&bytes[..split]).unwrap();
        events.extend(decoder.push(&bytes[split..]).unwrap());
        assert_eq!(events.len(), 2, "split at {split}");
        assert_eq!(events[0].event.as_deref(), Some("message_start"));
        assert_eq!(events[0].data, "{\"text\":\"é😀\"}");
        assert_eq!(events[1].data, "second");
    }
}

#[test]
fn incomplete_event_at_eof_is_discarded_strictly() {
    let mut decoder = SseDecoder::new();
    assert!(decoder.push(b"data: complete\n\n").unwrap().len() == 1);
    assert!(decoder.push(b"data: unterminated line").unwrap().is_empty());
    assert!(decoder.push(b"\ndata: next").unwrap().is_empty());
    decoder.finish();
    assert!(decoder.push(b"").unwrap().is_empty());
    assert!(decoder.push(b"\n\n").unwrap().is_empty());
}

#[test]
fn invalid_utf8_in_complete_line_is_reported_without_echoing_bytes() {
    let mut decoder = SseDecoder::new();
    assert!(matches!(decoder.push(b"data: ok\n\n").unwrap().len(), 1));
    let err = decoder.push(b"data: bad \xff\xfe\n\n").unwrap_err();
    assert!(matches!(err, SseError::InvalidUtf8(_)));
    assert!(!err.to_string().contains("bad"));
    // A trailing invalid byte without terminator has not formed a line yet.
    let mut decoder = SseDecoder::new();
    assert!(decoder.push(b"data: split \xF0\x9F").unwrap().is_empty());
    decoder.finish();
}

#[test]
fn leading_utf8_bom_is_ignored_only_at_stream_start() {
    let payload = b"\xEF\xBB\xBFdata: first\n\ndata: \xEF\xBB\xBFkept\n\n";
    let mut decoder = SseDecoder::new();
    let events = push_all(&mut decoder, payload);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].data, "first");
    assert_eq!(events[1].data, "\u{feff}kept");
}

#[test]
fn display_does_not_print_payload_contents() {
    let event = SseEvent {
        event: Some("delta".to_owned()),
        data: "sensitive body".to_owned(),
    };
    let shown = event.to_string();
    assert!(shown.contains("delta"));
    assert!(shown.contains("bytes"));
    assert!(!shown.contains("sensitive"));
}
