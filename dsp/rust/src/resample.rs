use rubato::{
    Resampler, SincFixedIn, SincInterpolationParameters, SincInterpolationType, WindowFunction,
};

/// Resamples mono 16-bit little-endian PCM from `in_rate` to `out_rate` using a
/// windowed sinc filter (`rubato`).
pub fn resample_pcm16(pcm: &[u8], in_rate: u32, out_rate: u32) -> Result<Vec<u8>, String> {
    if in_rate == 0 || out_rate == 0 {
        return Err("sample rate must be > 0".to_string());
    }
    if in_rate == out_rate || pcm.len() < 2 {
        return Ok(pcm.to_vec());
    }

    let in_samples: Vec<f32> = pcm
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| i16::from_le_bytes(*c) as f32 / 32768.0)
        .collect();

    let params = SincInterpolationParameters {
        sinc_len: 64,
        f_cutoff: 0.95,
        interpolation: SincInterpolationType::Linear,
        oversampling_factor: 64,
        window: WindowFunction::BlackmanHarris2,
    };

    let ratio = out_rate as f64 / in_rate as f64;
    let chunk_size = in_samples.len().max(1);
    let mut resampler = SincFixedIn::<f32>::new(ratio, 2.0, params, chunk_size, 1)
        .map_err(|e| format!("init resampler: {e}"))?;

    let waves_out = resampler
        .process(&[in_samples], None)
        .map_err(|e| format!("process resample: {e}"))?;

    let mut out = Vec::with_capacity(waves_out[0].len() * 2);
    for s in &waves_out[0] {
        let clamped = s.clamp(-1.0, 1.0);
        let v = (clamped * 32767.0).round() as i16;
        out.extend_from_slice(&v.to_le_bytes());
    }
    Ok(out)
}
