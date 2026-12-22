//! C ABI exports shared by the WASM (`wazero`) fallback and native `cdylib` (`purego`).

use std::slice;

use crate::SmartTurnBuffer;
#[cfg(not(target_arch = "wasm32"))]
use crate::engine::SmartTurnEngine;

#[unsafe(no_mangle)]
pub extern "C" fn st_alloc(len: usize) -> *mut u8 {
    let mut buf = Vec::<u8>::with_capacity(len);
    let ptr = buf.as_mut_ptr();
    std::mem::forget(buf);
    ptr
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_free(ptr: *mut u8, cap: usize) {
    if !ptr.is_null() && cap > 0 {
        // SAFETY: pointer and capacity allocated in this module.
        unsafe { drop(Vec::from_raw_parts(ptr, 0, cap)) };
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn st_new() -> *mut SmartTurnBuffer {
    Box::into_raw(Box::new(SmartTurnBuffer::new()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_free_handle(handle: *mut SmartTurnBuffer) {
    if !handle.is_null() {
        // SAFETY: handle created by `st_new`.
        unsafe { drop(Box::from_raw(handle)) };
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_append(handle: *mut SmartTurnBuffer, ptr: *const u8, len: usize) {
    if handle.is_null() || ptr.is_null() {
        return;
    }
    // SAFETY: valid handle and slice.
    let buf = unsafe { &mut *handle };
    let pcm = unsafe { slice::from_raw_parts(ptr, len) };
    buf.append_pcm16(pcm);
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_reset(handle: *mut SmartTurnBuffer) {
    if !handle.is_null() {
        // SAFETY: valid handle.
        unsafe { (*handle).reset() };
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_predict(handle: *mut SmartTurnBuffer) -> f32 {
    if handle.is_null() {
        return -1.0;
    }
    // SAFETY: valid handle.
    unsafe { (*handle).predict_completion_prob() }
}

/// Loads a SmartTurn v3.2 ONNX model directly from in-memory bytes.
#[cfg(not(target_arch = "wasm32"))]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_engine_new_from_memory(
    ptr: *const u8,
    len: usize,
    intra_threads: i32,
) -> *mut SmartTurnEngine {
    if ptr.is_null() || len == 0 {
        return std::ptr::null_mut();
    }
    // SAFETY: caller provides a valid byte slice for the duration of this call.
    let bytes = unsafe { slice::from_raw_parts(ptr, len) };
    let threads = intra_threads.max(1) as usize;
    match SmartTurnEngine::from_memory(bytes, threads) {
        Ok(engine) => Box::into_raw(Box::new(engine)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Loads a SmartTurn v3.2 ONNX model from a UTF-8 file path on disk.
#[cfg(not(target_arch = "wasm32"))]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_engine_new_from_file(
    path_ptr: *const u8,
    path_len: usize,
    intra_threads: i32,
) -> *mut SmartTurnEngine {
    if path_ptr.is_null() || path_len == 0 {
        return std::ptr::null_mut();
    }
    // SAFETY: caller provides a valid UTF-8 byte slice for the duration of this call.
    let raw = unsafe { slice::from_raw_parts(path_ptr, path_len) };
    let Ok(path) = std::str::from_utf8(raw) else {
        return std::ptr::null_mut();
    };
    let threads = intra_threads.max(1) as usize;
    match SmartTurnEngine::from_file(path, threads) {
        Ok(engine) => Box::into_raw(Box::new(engine)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Releases a `SmartTurnEngine` created by `st_engine_new_from_memory` or `st_engine_new_from_file`.
#[cfg(not(target_arch = "wasm32"))]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_engine_free(engine: *mut SmartTurnEngine) {
    if !engine.is_null() {
        // SAFETY: handle created by `st_engine_new_*`.
        unsafe { drop(Box::from_raw(engine)) };
    }
}

/// Runs ONNX inference on the audio accumulated in `handle` and returns the
/// completion probability in `[0.0, 1.0]`, or `-1.0` on error.
#[cfg(not(target_arch = "wasm32"))]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn st_engine_predict(
    engine: *const SmartTurnEngine,
    handle: *const SmartTurnBuffer,
) -> f32 {
    if engine.is_null() || handle.is_null() {
        return -1.0;
    }
    // SAFETY: valid engine and buffer pointers.
    let eng = unsafe { &*engine };
    let buf = unsafe { &*handle };
    eng.predict_buffer(buf).unwrap_or(-1.0)
}
