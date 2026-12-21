//! WASM ABI exports for the Go `wazero` host.

use std::slice;

use crate::SmartTurnBuffer;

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
