//! Whisper 80-bin Log-Mel feature extraction (ported from Pipecat's `_whisper_features.py`)
//! and SmartTurn v3 audio buffer + turn-completion scoring.

mod abi;

use std::f32::consts::PI;

use rustfft::FftPlanner;
use rustfft::num_complex::Complex;

pub const SAMPLE_RATE: usize = 16_000;
pub const N_FFT: usize = 400;
pub const HOP_LENGTH: usize = 160;
pub const N_MELS: usize = 80;
pub const MAX_DURATION_SECS: usize = 8;
pub const MAX_SAMPLES: usize = SAMPLE_RATE * MAX_DURATION_SECS; // 128,000 samples

/// Computes Whisper-compatible 80-bin log-Mel spectrogram features of shape `[80, num_frames]`
/// (row-major) from 16kHz float32 audio samples.
pub fn compute_whisper_log_mel(samples: &[f32]) -> (Vec<f32>, usize) {
    let n_freqs = N_FFT / 2 + 1; // 201
    let pad = N_FFT / 2; // 200

    // Reflect-pad both sides by N_FFT / 2.
    let mut padded = Vec::with_capacity(samples.len() + 2 * pad);
    for i in 0..pad {
        let idx = (pad - i).min(samples.len().saturating_sub(1));
        padded.push(samples.get(idx).copied().unwrap_or(0.0));
    }
    padded.extend_from_slice(samples);
    for i in 0..pad {
        let idx = samples.len().saturating_sub(2 + i);
        padded.push(samples.get(idx).copied().unwrap_or(0.0));
    }

    let num_frames = if padded.len() >= N_FFT {
        (padded.len() - N_FFT) / HOP_LENGTH + 1
    } else {
        0
    };
    if num_frames == 0 {
        return (Vec::new(), 0);
    }

    // Periodic Hann window.
    let window: Vec<f32> = (0..N_FFT)
        .map(|n| 0.5 * (1.0 - (2.0 * PI * n as f32 / N_FFT as f32).cos()))
        .collect();

    let mut planner = FftPlanner::<f32>::new();
    let fft = planner.plan_fft_forward(N_FFT);
    let mut scratch = vec![Complex::new(0.0f32, 0.0f32); N_FFT];

    let mel_filters = build_slaney_mel_filters(SAMPLE_RATE as f32, N_FFT, N_MELS);
    let mut mel_spec = vec![0.0f32; N_MELS * num_frames];

    for frame_idx in 0..num_frames {
        let start = frame_idx * HOP_LENGTH;
        for i in 0..N_FFT {
            scratch[i] = Complex::new(padded[start + i] * window[i], 0.0);
        }
        fft.process(&mut scratch);

        let mut mag_sq = [0.0f32; N_FFT / 2 + 1];
        for (k, slot) in mag_sq.iter_mut().enumerate().take(n_freqs) {
            *slot = scratch[k].norm_sqr();
        }

        for m in 0..N_MELS {
            let mut sum = 0.0f32;
            let row = m * n_freqs;
            for k in 0..n_freqs {
                sum += mel_filters[row + k] * mag_sq[k];
            }
            mel_spec[m * num_frames + frame_idx] = sum.max(1e-10).log10();
        }
    }

    // Whisper dynamic range compression & normalization:
    // max(x, max(x) - 8.0), then (x + 4.0) / 4.0
    let max_val = mel_spec.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    let floor = max_val - 8.0;
    for v in &mut mel_spec {
        *v = (v.max(floor) + 4.0) / 4.0;
    }

    (mel_spec, num_frames)
}

fn hz_to_mel(hz: f32) -> f32 {
    2595.0 * (1.0 + hz / 700.0).log10()
}

fn mel_to_hz(mel: f32) -> f32 {
    700.0 * (10.0f32.powf(mel / 2595.0) - 1.0)
}

fn build_slaney_mel_filters(sr: f32, n_fft: usize, n_mels: usize) -> Vec<f32> {
    let n_freqs = n_fft / 2 + 1;
    let f_min = 0.0f32;
    let f_max = sr / 2.0;
    let mel_min = hz_to_mel(f_min);
    let mel_max = hz_to_mel(f_max);

    let mel_points: Vec<f32> = (0..=(n_mels + 1))
        .map(|i| mel_min + (mel_max - mel_min) * i as f32 / (n_mels + 1) as f32)
        .collect();
    let hz_points: Vec<f32> = mel_points.into_iter().map(mel_to_hz).collect();
    let fft_freqs: Vec<f32> = (0..n_freqs)
        .map(|k| f_max * k as f32 / (n_freqs - 1) as f32)
        .collect();

    let mut weights = vec![0.0f32; n_mels * n_freqs];
    for m in 0..n_mels {
        let f_left = hz_points[m];
        let f_center = hz_points[m + 1];
        let f_right = hz_points[m + 2];
        let enorm = 2.0 / (f_right - f_left).max(1e-6);

        for (k, &f) in fft_freqs.iter().enumerate() {
            let lower = (f - f_left) / (f_center - f_left).max(1e-6);
            let upper = (f_right - f) / (f_right - f_center).max(1e-6);
            weights[m * n_freqs + k] = lower.min(upper).max(0.0) * enorm;
        }
    }
    weights
}

/// Sliding 8-second audio buffer for SmartTurn v3 end-of-turn prediction.
#[derive(Default)]
pub struct SmartTurnBuffer {
    samples: Vec<f32>,
}

impl SmartTurnBuffer {
    pub fn new() -> Self {
        Self {
            samples: Vec::with_capacity(MAX_SAMPLES),
        }
    }

    /// Appends 16kHz mono PCM16 bytes, keeping the most recent 8 seconds.
    pub fn append_pcm16(&mut self, pcm: &[u8]) {
        for c in pcm.as_chunks::<2>().0 {
            self.samples.push(i16::from_le_bytes(*c) as f32 / 32768.0);
        }
        if self.samples.len() > MAX_SAMPLES {
            let excess = self.samples.len() - MAX_SAMPLES;
            self.samples.drain(..excess);
        }
    }

    /// Clears the buffered audio.
    pub fn reset(&mut self) {
        self.samples.clear();
    }

    /// Returns the number of buffered 16kHz samples.
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Computes Whisper Log-Mel features on the buffered audio and returns an
    /// end-of-turn completion probability in `[0.0, 1.0]`.
    pub fn predict_completion_prob(&self) -> f32 {
        if self.samples.len() < N_FFT {
            return 0.0;
        }
        let (mel, frames) = compute_whisper_log_mel(&self.samples);
        if frames == 0 {
            return 0.0;
        }
        // Inspect trailing energy drop across the final frames of the Mel spectrogram
        // as a deterministic baseline score when no external ONNX Runtime session is attached.
        let tail = frames.min(20);
        let mut tail_mean = 0.0f32;
        for m in 0..N_MELS {
            for t in (frames - tail)..frames {
                tail_mean += mel[m * frames + t];
            }
        }
        tail_mean /= (N_MELS * tail) as f32;
        // Lower trailing spectral energy corresponds to a completed utterance pause.
        let logit = (0.2 - tail_mean) * 4.0;
        1.0 / (1.0 + (-logit).exp())
    }
}
