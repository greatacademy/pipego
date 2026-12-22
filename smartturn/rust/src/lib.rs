//! Whisper 80-bin Log-Mel feature extraction (bit-close port of Pipecat's
//! `_whisper_features.py` / `local_smart_turn_v3.py`) and SmartTurn v3 audio
//! buffer + ONNX Runtime (`ort`) / baseline turn-completion scoring.

mod abi;
#[cfg(not(target_arch = "wasm32"))]
pub mod engine;

use std::f64::consts::PI;

use rustfft::FftPlanner;
use rustfft::num_complex::Complex;

pub const SAMPLE_RATE: usize = 16_000;
pub const N_FFT: usize = 400;
pub const HOP_LENGTH: usize = 160;
pub const N_MELS: usize = 80;
pub const MAX_DURATION_SECS: usize = 8;
pub const MAX_SAMPLES: usize = SAMPLE_RATE * MAX_DURATION_SECS; // 128,000 samples
pub const TARGET_FRAMES: usize = MAX_SAMPLES / HOP_LENGTH; // 800 frames

const MEL_FLOOR: f64 = 1e-10;
const NORM_VARIANCE_EPS: f32 = 1e-7;

/// Left-pads audio with zeros to `MAX_SAMPLES` (8 seconds at 16kHz), or truncates
/// to the trailing `MAX_SAMPLES` if longer, matching Pipecat's
/// `truncate_audio_to_last_n_seconds`.
pub fn pad_or_truncate_8s(samples: &[f32]) -> Vec<f32> {
    if samples.len() >= MAX_SAMPLES {
        samples[samples.len() - MAX_SAMPLES..].to_vec()
    } else {
        let mut out = vec![0.0f32; MAX_SAMPLES];
        let offset = MAX_SAMPLES - samples.len();
        out[offset..].copy_from_slice(samples);
        out
    }
}

/// Computes Whisper-compatible 80-bin log-Mel spectrogram features of fixed shape
/// `[80, 800]` (row-major, 64,000 floats) from 16kHz float32 audio samples.
///
/// Mirrors Pipecat's `LocalSmartTurnAnalyzerV3._predict_endpoint` +
/// `compute_whisper_log_mel_features(..., do_normalize=True)`:
/// 1. Left-pad with zeros (or keep trailing) to 128,000 samples (8s).
/// 2. Zero-mean, unit-variance waveform normalization in `f32` (`eps = 1e-7`).
/// 3. Reflect-pad by `N_FFT / 2` (200), periodic Hann window, `f64` FFT power spectrum.
/// 4. Slaney-scale triangular Mel filterbank (80 bins, area-normalized).
/// 5. Drop trailing frame (`801 -> 800`), `log10(max(1e-10, x))`, dynamic range
///    clamp `max(x, max(x) - 8.0)`, rescale `(x + 4.0) / 4.0`.
pub fn compute_whisper_log_mel(samples: &[f32]) -> (Vec<f32>, usize) {
    let mut x = pad_or_truncate_8s(samples);

    // Zero-mean unit-variance waveform normalization in f32 (matches WhisperFeatureExtractor).
    let n = x.len() as f64;
    let mean = (x.iter().map(|&v| v as f64).sum::<f64>() / n) as f32;
    let var = (x
        .iter()
        .map(|&v| {
            let d = (v - mean) as f64;
            d * d
        })
        .sum::<f64>()
        / n) as f32;
    let inv_std = 1.0f32 / (var + NORM_VARIANCE_EPS).sqrt();
    for v in &mut x {
        *v = (*v - mean) * inv_std;
    }

    let n_freqs = N_FFT / 2 + 1; // 201
    let pad = N_FFT / 2; // 200

    // Reflect-pad both sides by N_FFT / 2 in f64 (matches np.pad(..., mode="reflect")).
    let mut padded = Vec::with_capacity(x.len() + 2 * pad);
    for i in 0..pad {
        let idx = (pad - i).min(x.len() - 1);
        padded.push(x[idx] as f64);
    }
    padded.extend(x.iter().map(|&v| v as f64));
    for i in 0..pad {
        let idx = x.len().saturating_sub(2 + i);
        padded.push(x[idx] as f64);
    }

    // Periodic Hann window matching `np.hanning(N_FFT + 1)[:-1]`.
    let window: Vec<f64> = (0..N_FFT)
        .map(|i| 0.5 * (1.0 - (2.0 * PI * i as f64 / N_FFT as f64).cos()))
        .collect();

    let mut planner = FftPlanner::<f64>::new();
    let fft = planner.plan_fft_forward(N_FFT);
    let mut scratch = vec![Complex::new(0.0f64, 0.0f64); N_FFT];

    let mel_filters = build_slaney_mel_filters(SAMPLE_RATE as f64, N_FFT, N_MELS);
    let mut mel_spec = vec![0.0f64; N_MELS * TARGET_FRAMES];

    // Drop the trailing (801st) frame to match `log_spec[:, :-1]` -> 800 frames.
    for frame_idx in 0..TARGET_FRAMES {
        let start = frame_idx * HOP_LENGTH;
        for i in 0..N_FFT {
            scratch[i] = Complex::new(padded[start + i] * window[i], 0.0);
        }
        fft.process(&mut scratch);

        let mut mag_sq = [0.0f64; N_FFT / 2 + 1];
        for (k, slot) in mag_sq.iter_mut().enumerate().take(n_freqs) {
            *slot = scratch[k].norm_sqr();
        }

        for m in 0..N_MELS {
            let mut sum = 0.0f64;
            let row = m * n_freqs;
            for k in 0..n_freqs {
                sum += mel_filters[row + k] * mag_sq[k];
            }
            mel_spec[m * TARGET_FRAMES + frame_idx] = sum.max(MEL_FLOOR).log10();
        }
    }

    let max_val = mel_spec.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let floor = max_val - 8.0;
    let out: Vec<f32> = mel_spec
        .into_iter()
        .map(|v| ((v.max(floor) + 4.0) / 4.0) as f32)
        .collect();

    (out, TARGET_FRAMES)
}

/// Slaney Hz-to-Mel scale (linear below 1000 Hz, logarithmic at/above 1000 Hz).
fn hz_to_mel_slaney(hz: f64) -> f64 {
    const MIN_LOG_HZ: f64 = 1000.0;
    const MIN_LOG_MEL: f64 = 15.0;
    let logstep = 27.0 / 6.4f64.ln();
    if hz >= MIN_LOG_HZ {
        MIN_LOG_MEL + (hz / MIN_LOG_HZ).ln() * logstep
    } else {
        3.0 * hz / 200.0
    }
}

/// Slaney Mel-to-Hz inverse scale.
fn mel_to_hz_slaney(mel: f64) -> f64 {
    const MIN_LOG_HZ: f64 = 1000.0;
    const MIN_LOG_MEL: f64 = 15.0;
    let logstep = 6.4f64.ln() / 27.0;
    if mel >= MIN_LOG_MEL {
        MIN_LOG_HZ * (logstep * (mel - MIN_LOG_MEL)).exp()
    } else {
        200.0 * mel / 3.0
    }
}

fn build_slaney_mel_filters(sr: f64, n_fft: usize, n_mels: usize) -> Vec<f64> {
    let n_freqs = n_fft / 2 + 1;
    let f_min = 0.0f64;
    let f_max = sr / 2.0;
    let mel_min = hz_to_mel_slaney(f_min);
    let mel_max = hz_to_mel_slaney(f_max);

    let mel_points: Vec<f64> = (0..=(n_mels + 1))
        .map(|i| mel_min + (mel_max - mel_min) * i as f64 / (n_mels + 1) as f64)
        .collect();
    let hz_points: Vec<f64> = mel_points.into_iter().map(mel_to_hz_slaney).collect();
    let fft_freqs: Vec<f64> = (0..n_freqs)
        .map(|k| f_max * k as f64 / (n_freqs - 1) as f64)
        .collect();

    let mut weights = vec![0.0f64; n_mels * n_freqs];
    for m in 0..n_mels {
        let f_left = hz_points[m];
        let f_center = hz_points[m + 1];
        let f_right = hz_points[m + 2];
        let enorm = 2.0 / (f_right - f_left).max(1e-12);

        for (k, &f) in fft_freqs.iter().enumerate() {
            let lower = (f - f_left) / (f_center - f_left).max(1e-12);
            let upper = (f_right - f) / (f_right - f_center).max(1e-12);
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

    /// Returns the raw buffered float32 samples.
    pub fn samples(&self) -> &[f32] {
        &self.samples
    }

    /// Computes Whisper Log-Mel features `[80, 800]` on the buffered audio.
    pub fn log_mel_features(&self) -> (Vec<f32>, usize) {
        compute_whisper_log_mel(&self.samples)
    }

    /// Fallback deterministic baseline score when running without ONNX weights (e.g. WASM).
    pub fn predict_completion_prob(&self) -> f32 {
        if self.samples.len() < N_FFT {
            return 0.0;
        }
        let (mel, frames) = compute_whisper_log_mel(&self.samples);
        if frames == 0 {
            return 0.0;
        }
        let tail = frames.min(20);
        let mut tail_mean = 0.0f32;
        for m in 0..N_MELS {
            for t in (frames - tail)..frames {
                tail_mean += mel[m * frames + t];
            }
        }
        tail_mean /= (N_MELS * tail) as f32;
        let logit = (0.2 - tail_mean) * 4.0;
        1.0 / (1.0 + (-logit).exp())
    }
}
