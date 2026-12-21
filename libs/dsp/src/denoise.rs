use nnnoiseless::{DenoiseState, FRAME_SIZE};

/// Stateful RNNoise denoiser operating on 48kHz mono PCM16 frames (480 samples / 10ms).
pub struct RnnoiseDenoiser {
    state: Box<DenoiseState<'static>>,
}

impl Default for RnnoiseDenoiser {
    fn default() -> Self {
        Self::new()
    }
}

impl RnnoiseDenoiser {
    /// Creates a new RNNoise denoiser instance.
    pub fn new() -> Self {
        Self {
            state: DenoiseState::new(),
        }
    }

    /// Denoises mono 48kHz PCM16 audio in 480-sample (10ms) frames.
    /// Any trailing samples shorter than one frame are copied through unchanged.
    pub fn process_pcm16(&mut self, pcm: &[u8]) -> Vec<u8> {
        let total_samples = pcm.len() / 2;
        let mut out = Vec::with_capacity(pcm.len());
        let mut in_buf = [0.0f32; FRAME_SIZE];
        let mut out_buf = [0.0f32; FRAME_SIZE];

        let mut offset = 0;
        while offset + FRAME_SIZE <= total_samples {
            for (i, slot) in in_buf.iter_mut().enumerate() {
                let idx = (offset + i) * 2;
                *slot = i16::from_le_bytes([pcm[idx], pcm[idx + 1]]) as f32;
            }
            self.state.process_frame(&mut out_buf, &in_buf);
            for sample in &out_buf {
                let v = sample.clamp(-32768.0, 32767.0).round() as i16;
                out.extend_from_slice(&v.to_le_bytes());
            }
            offset += FRAME_SIZE;
        }

        if offset * 2 < pcm.len() {
            out.extend_from_slice(&pcm[offset * 2..]);
        }
        out
    }
}
