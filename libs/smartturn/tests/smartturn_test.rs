use pipego_smartturn::{MAX_SAMPLES, N_MELS, SmartTurnBuffer, compute_whisper_log_mel};

// source: tests/test_base_smart_turn_buffer.py
#[test]
fn smart_turn_buffer_caps_at_8_seconds_and_extracts_log_mel() {
    let mut buf = SmartTurnBuffer::new();
    // Append 1 second of silence (16,000 samples = 32,000 bytes).
    buf.append_pcm16(&vec![0u8; 32_000]);
    assert_eq!(buf.len(), 16_000);

    let (mel, frames) = compute_whisper_log_mel(&vec![0.0f32; 16_000]);
    assert!(frames >= 99);
    assert_eq!(mel.len(), N_MELS * frames);

    let prob = buf.predict_completion_prob();
    assert!((0.0..=1.0).contains(&prob));

    // Exceeding 8 seconds must retain only the trailing MAX_SAMPLES.
    for _ in 0..10 {
        buf.append_pcm16(&vec![0u8; 32_000]);
    }
    assert_eq!(buf.len(), MAX_SAMPLES);
    buf.reset();
    assert!(buf.is_empty());
}
