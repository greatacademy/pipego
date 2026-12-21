//! Native ONNX Runtime (`ort`) inference engine for SmartTurn v3.2.

use std::path::Path;
use std::sync::{Mutex, OnceLock};

use ort::environment::Environment;
use ort::session::Session;
use ort::session::builder::GraphOptimizationLevel;
use ort::value::Tensor;

use crate::{N_MELS, SmartTurnBuffer, TARGET_FRAMES, compute_whisper_log_mel};

fn ort_env() -> Result<&'static Environment, String> {
    static ENV: OnceLock<Result<Environment, String>> = OnceLock::new();
    ENV.get_or_init(|| {
        ort::init()
            .with_name("pipego-smartturn")
            .build()
            .map_err(|e| format!("ort init: {e}"))
    })
    .as_ref()
    .map_err(|e| e.clone())
}

/// Native SmartTurn v3.2 ONNX Runtime inference engine.
pub struct SmartTurnEngine {
    session: Mutex<Session>,
}

impl SmartTurnEngine {
    /// Loads a SmartTurn v3.x ONNX model directly from in-memory bytes (e.g. Go `//go:embed`).
    pub fn from_memory(model_bytes: &[u8], intra_threads: usize) -> Result<Self, String> {
        let env = ort_env()?;
        let threads = intra_threads.max(1);
        let session = Session::builder(env)
            .map_err(|e| format!("ort session builder: {e}"))?
            .with_optimization_level(GraphOptimizationLevel::Level3)
            .map_err(|e| format!("ort optimization level: {e}"))?
            .with_intra_threads(threads)
            .map_err(|e| format!("ort intra threads: {e}"))?
            .with_inter_threads(1)
            .map_err(|e| format!("ort inter threads: {e}"))?
            .commit_from_memory(model_bytes)
            .map_err(|e| format!("ort load from memory: {e}"))?;
        Ok(Self {
            session: Mutex::new(session),
        })
    }

    /// Loads a SmartTurn v3.x ONNX model from a file on disk (e.g. Docker volume / image path).
    pub fn from_file(path: impl AsRef<Path>, intra_threads: usize) -> Result<Self, String> {
        let env = ort_env()?;
        let threads = intra_threads.max(1);
        let session = Session::builder(env)
            .map_err(|e| format!("ort session builder: {e}"))?
            .with_optimization_level(GraphOptimizationLevel::Level3)
            .map_err(|e| format!("ort optimization level: {e}"))?
            .with_intra_threads(threads)
            .map_err(|e| format!("ort intra threads: {e}"))?
            .with_inter_threads(1)
            .map_err(|e| format!("ort inter threads: {e}"))?
            .commit_from_file(path)
            .map_err(|e| format!("ort load from file: {e}"))?;
        Ok(Self {
            session: Mutex::new(session),
        })
    }

    /// Runs Whisper Log-Mel feature extraction and ONNX inference on 16kHz float32 audio.
    /// Returns the sigmoid end-of-turn completion probability in `[0.0, 1.0]`.
    pub fn predict_samples(&self, samples: &[f32]) -> Result<f32, String> {
        let (mel, frames) = compute_whisper_log_mel(samples);
        debug_assert_eq!(frames, TARGET_FRAMES);
        let input = Tensor::from_array(([1usize, N_MELS, frames], mel))
            .map_err(|e| format!("ort input tensor: {e}"))?;

        let mut session = self
            .session
            .lock()
            .map_err(|_| "ort session mutex poisoned".to_string())?;
        let outputs = session
            .run(ort::inputs!["input_features" => input])
            .map_err(|e| format!("ort run: {e}"))?;

        let (_, data) = outputs[0]
            .try_extract_tensor::<f32>()
            .map_err(|e| format!("ort output tensor: {e}"))?;
        data.first()
            .copied()
            .ok_or_else(|| "ort returned empty output tensor".to_string())
    }

    /// Runs end-of-turn inference on the audio accumulated in `buf`.
    pub fn predict_buffer(&self, buf: &SmartTurnBuffer) -> Result<f32, String> {
        self.predict_samples(buf.samples())
    }
}
