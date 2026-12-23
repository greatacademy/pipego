//! Pipego audio DSP and Silero VAD kernel compiled to WASM for `wazero`.

mod abi;
pub mod denoise;
pub mod resample;
pub mod vad;

pub use denoise::RnnoiseDenoiser;
pub use resample::resample_pcm16;
pub use vad::SileroVad;
