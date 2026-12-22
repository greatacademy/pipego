//! C/WASM ABI exports for the Go `wazero` host.
//! All `unsafe` code is isolated to this module.

use std::slice;

use crate::{RnnoiseDenoiser, SileroVad, resample_pcm16};

/// Allocates `len` bytes in WASM linear memory and returns a pointer.
#[unsafe(no_mangle)]
pub extern "C" fn dsp_alloc(len: usize) -> *mut u8 {
    let mut buf = Vec::<u8>::with_capacity(len);
    let ptr = buf.as_mut_ptr();
    std::mem::forget(buf);
    ptr
}

/// Frees a buffer previously allocated by `dsp_alloc` or returned by a DSP function.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_free(ptr: *mut u8, cap: usize) {
    if !ptr.is_null() && cap > 0 {
        // SAFETY: caller passes a pointer and capacity allocated via Vec in this module.
        unsafe {
            drop(Vec::from_raw_parts(ptr, 0, cap));
        }
    }
}

/// Resamples mono PCM16 bytes from `in_rate` to `out_rate`.
/// Returns a packed u64 `(ptr << 32) | len` (0 on error).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_resample_pcm16(
    in_ptr: *const u8,
    in_len: usize,
    in_rate: u32,
    out_rate: u32,
) -> u64 {
    if in_ptr.is_null() {
        return 0;
    }
    // SAFETY: host guarantees valid slice for the duration of the call.
    let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };
    let Ok(mut out) = resample_pcm16(input, in_rate, out_rate) else {
        return 0;
    };
    out.shrink_to_fit();
    let len = out.len() as u64;
    let ptr = out.as_mut_ptr() as usize as u64;
    std::mem::forget(out);
    (ptr << 32) | len
}

/// Creates a stateful RNNoise denoiser handle.
#[unsafe(no_mangle)]
pub extern "C" fn dsp_denoiser_new() -> *mut RnnoiseDenoiser {
    Box::into_raw(Box::new(RnnoiseDenoiser::new()))
}

/// Frees an RNNoise denoiser handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_denoiser_free(handle: *mut RnnoiseDenoiser) {
    if !handle.is_null() {
        // SAFETY: handle was created by `dsp_denoiser_new`.
        unsafe {
            drop(Box::from_raw(handle));
        }
    }
}

/// Denoises 48kHz mono PCM16 bytes. Returns packed `(ptr << 32) | len`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_denoiser_process(
    handle: *mut RnnoiseDenoiser,
    in_ptr: *const u8,
    in_len: usize,
) -> u64 {
    if handle.is_null() || in_ptr.is_null() {
        return 0;
    }
    // SAFETY: valid handle and slice provided by host.
    let denoiser = unsafe { &mut *handle };
    let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };
    let mut out = denoiser.process_pcm16(input);
    out.shrink_to_fit();
    let len = out.len() as u64;
    let ptr = out.as_mut_ptr() as usize as u64;
    std::mem::forget(out);
    (ptr << 32) | len
}

/// Initializes a Silero VAD instance from ONNX bytes. Returns null on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_vad_new(model_ptr: *const u8, model_len: usize) -> *mut SileroVad {
    if model_ptr.is_null() || model_len == 0 {
        return std::ptr::null_mut();
    }
    // SAFETY: host guarantees valid model slice.
    let bytes = unsafe { slice::from_raw_parts(model_ptr, model_len) };
    match SileroVad::from_onnx_bytes(bytes) {
        Ok(vad) => Box::into_raw(Box::new(vad)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Resets Silero VAD hidden state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_vad_reset(handle: *mut SileroVad) {
    if !handle.is_null() {
        // SAFETY: handle was created by `dsp_vad_new`.
        unsafe { (*handle).reset() };
    }
}

/// Frees a Silero VAD handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_vad_free(handle: *mut SileroVad) {
    if !handle.is_null() {
        // SAFETY: handle was created by `dsp_vad_new`.
        unsafe {
            drop(Box::from_raw(handle));
        }
    }
}

/// Runs Silero VAD on 16kHz mono PCM16 bytes. Returns probability in [0, 1], or -1.0 on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsp_vad_process(
    handle: *mut SileroVad,
    in_ptr: *const u8,
    in_len: usize,
) -> f32 {
    if handle.is_null() || in_ptr.is_null() {
        return -1.0;
    }
    // SAFETY: valid handle and slice provided by host.
    let vad = unsafe { &mut *handle };
    let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };
    vad.process_pcm16_16k(input).unwrap_or(-1.0)
}
