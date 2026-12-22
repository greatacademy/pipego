use pipego_dsp::{RnnoiseDenoiser, SileroVad, resample_pcm16};

#[test]
fn resample_16k_to_8k() {
    // 20ms @ 16kHz = 320 samples = 640 bytes
    let pcm = vec![0u8; 640];
    let out = resample_pcm16(&pcm, 16000, 8000).expect("resample failed");
    assert!(!out.is_empty());
    assert_eq!(out.len() % 2, 0);
}

#[test]
fn denoise_48k_frame() {
    let mut denoiser = RnnoiseDenoiser::new();
    // 10ms @ 48kHz = 480 samples = 960 bytes
    let pcm = vec![0u8; 960];
    let out = denoiser.process_pcm16(&pcm);
    assert_eq!(out.len(), 960);
}

#[test]
fn silero_vad_runs_on_silence() {
    let model = include_bytes!("../models/silero_vad.onnx");
    let mut vad = SileroVad::from_onnx_bytes(model).expect("load silero_vad.onnx");
    // 32ms @ 16kHz = 512 samples = 1024 bytes of silence
    let silence = vec![0u8; 1024];
    let prob = vad.process_pcm16_16k(&silence).expect("run silero vad");
    assert!((0.0..=1.0).contains(&prob), "prob out of range: {prob}");
    assert!(
        prob < 0.2,
        "silence should have low speech prob, got {prob}"
    );
    vad.reset();
}
