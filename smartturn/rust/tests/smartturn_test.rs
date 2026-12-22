use std::path::Path;

use pipego_smartturn::{
    MAX_SAMPLES, N_MELS, SmartTurnBuffer, TARGET_FRAMES, compute_whisper_log_mel,
    pad_or_truncate_8s,
};

// source: tests/test_base_smart_turn_buffer.py
#[test]
fn smart_turn_buffer_caps_at_8_seconds_and_extracts_log_mel() {
    let mut buf = SmartTurnBuffer::new();
    // Append 1 second of silence (16,000 samples = 32,000 bytes).
    buf.append_pcm16(&vec![0u8; 32_000]);
    assert_eq!(buf.len(), 16_000);

    // Left-padding puts short audio at the end of the 8-second window.
    let padded = pad_or_truncate_8s(&[1.0f32, 2.0, 3.0]);
    assert_eq!(padded.len(), MAX_SAMPLES);
    assert_eq!(padded[0], 0.0);
    assert_eq!(&padded[MAX_SAMPLES - 3..], &[1.0, 2.0, 3.0]);

    let (mel, frames) = compute_whisper_log_mel(&vec![0.0f32; 16_000]);
    assert_eq!(frames, TARGET_FRAMES);
    assert_eq!(mel.len(), N_MELS * TARGET_FRAMES);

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

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn smart_turn_v3_onnx_inference_from_file_and_memory() {
    use pipego_smartturn::engine::SmartTurnEngine;

    let model_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../assets/smart-turn-v3.2-cpu.onnx");
    let model_bytes = std::fs::read(&model_path).expect("read smart-turn-v3.2-cpu.onnx");

    let eng_file = SmartTurnEngine::from_file(&model_path, 1).expect("load engine from file");
    let eng_mem = SmartTurnEngine::from_memory(&model_bytes, 1).expect("load engine from memory");

    // 1 second of 440Hz tone followed by 0.5s silence.
    let mut samples = Vec::with_capacity(24_000);
    for i in 0..16_000 {
        let t = i as f32 / 16_000.0;
        samples.push(0.2 * (2.0 * std::f32::consts::PI * 440.0 * t).sin());
    }
    samples.resize(24_000, 0.0);

    let p_file = eng_file.predict_samples(&samples).expect("predict file");
    let p_mem = eng_mem.predict_samples(&samples).expect("predict mem");

    assert!(
        (0.0..=1.0).contains(&p_file),
        "p_file out of range: {p_file}"
    );
    assert!(
        (p_file - p_mem).abs() < 1e-6,
        "file ({p_file}) and memory ({p_mem}) predictions should match"
    );
}
