//! WASM ABI exports for the Go `wazero` host. All `unsafe` is isolated here.

use std::slice;

use crate::{SentenceSegmenter, parse_expressive_tags, strip_markdown};

fn pack_bytes(mut out: Vec<u8>) -> u64 {
    out.shrink_to_fit();
    let len = out.len() as u64;
    let ptr = out.as_mut_ptr() as usize as u64;
    std::mem::forget(out);
    (ptr << 32) | len
}

#[unsafe(no_mangle)]
pub extern "C" fn text_alloc(len: usize) -> *mut u8 {
    let mut buf = Vec::<u8>::with_capacity(len);
    let ptr = buf.as_mut_ptr();
    std::mem::forget(buf);
    ptr
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn text_free(ptr: *mut u8, cap: usize) {
    if !ptr.is_null() && cap > 0 {
        // SAFETY: pointer and capacity originate from Vec in this module.
        unsafe { drop(Vec::from_raw_parts(ptr, 0, cap)) };
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn text_segmenter_new() -> *mut SentenceSegmenter {
    Box::into_raw(Box::new(SentenceSegmenter::new()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn text_segmenter_free(handle: *mut SentenceSegmenter) {
    if !handle.is_null() {
        // SAFETY: handle created by `text_segmenter_new`.
        unsafe { drop(Box::from_raw(handle)) };
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn text_segmenter_push(
    handle: *mut SentenceSegmenter,
    ptr: *const u8,
    len: usize,
) -> u64 {
    if handle.is_null() || ptr.is_null() {
        return 0;
    }
    // SAFETY: host guarantees valid handle and UTF-8 slice.
    let seg = unsafe { &mut *handle };
    let bytes = unsafe { slice::from_raw_parts(ptr, len) };
    let Ok(chunk) = std::str::from_utf8(bytes) else {
        return 0;
    };
    let sentences = seg.push(chunk);
    let Ok(json) = serde_json::to_vec(&sentences) else {
        return 0;
    };
    pack_bytes(json)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn text_segmenter_flush(handle: *mut SentenceSegmenter) -> u64 {
    if handle.is_null() {
        return 0;
    }
    // SAFETY: handle created by `text_segmenter_new`.
    let seg = unsafe { &mut *handle };
    let out: Vec<String> = seg.flush().into_iter().collect();
    let Ok(json) = serde_json::to_vec(&out) else {
        return 0;
    };
    pack_bytes(json)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn text_strip_markdown(ptr: *const u8, len: usize) -> u64 {
    if ptr.is_null() {
        return 0;
    }
    // SAFETY: host guarantees valid slice.
    let bytes = unsafe { slice::from_raw_parts(ptr, len) };
    let Ok(input) = std::str::from_utf8(bytes) else {
        return 0;
    };
    pack_bytes(strip_markdown(input).into_bytes())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn text_parse_expressive(ptr: *const u8, len: usize) -> u64 {
    if ptr.is_null() {
        return 0;
    }
    // SAFETY: host guarantees valid slice.
    let bytes = unsafe { slice::from_raw_parts(ptr, len) };
    let Ok(input) = std::str::from_utf8(bytes) else {
        return 0;
    };
    let segs = parse_expressive_tags(input);
    let Ok(json) = serde_json::to_vec(&segs) else {
        return 0;
    };
    pack_bytes(json)
}
