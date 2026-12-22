//! Runtime FFI bridge between PipeGo (`CGO_ENABLED=0` via `purego`) and Daily's
//! official native WebRTC engine (`libdaily_core.{dylib,so,dll}` from `daily-core-sdk`).
//!
//! `libdaily_core` is loaded dynamically at runtime via `libloading`, so this
//! crate compiles and runs unit tests without requiring the proprietary binary
//! at build time. When `libdaily_core` is supplied at runtime, every
//! `#[repr(C)]` struct-by-value call and multi-threaded WebRTC callback is
//! handled safely in Rust and exposed to Go over a flat, register-only C-ABI.

use std::collections::VecDeque;
use std::ffi::{CStr, CString, c_char, c_void};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use libloading::Library;
use serde::Deserialize;

/// C-ABI version returned by `pipego_daily_abi_version`.
pub const ABI_VERSION: u32 = 1;

/// Inbound event kind: UTF-8 JSON event string from `on_event`.
pub const EVENT_JSON: u8 = 1;

/// Inbound event kind: PCM16 audio frame from `on_audio_data`.
/// Payload layout: `[u16_le peer_id_len][peer_id bytes][pcm16 bytes]`.
/// Meta layout: `(sample_rate << 16) | num_channels`.
pub const EVENT_AUDIO: u8 = 2;

/// Inbound event kind: video frame from `on_video_frame`.
/// Payload layout: `[u16_le peer_id_len][peer_id bytes][u16_le fmt_len][fmt bytes][frame bytes]`.
/// Meta layout: `(width << 16) | height`.
pub const EVENT_VIDEO: u8 = 3;

const MAX_EVENT_QUEUE: usize = 1024;
const DAILY_ABOUT_LIBRARY: &[u8] = b"daily-core-sdk\0";
const DAILY_ABOUT_VERSION: &[u8] = b"0.28.0\0";
const EMPTY_CSTR: &[u8] = b"\0";

// ---------------------------------------------------------------------------
// Exact `daily_core.h` v0.28.0 C-ABI types
// ---------------------------------------------------------------------------

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DailyCallState {
    Initialized = 0,
    Joining = 1,
    Joined = 2,
    Leaving = 3,
    Left = 4,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DailyLogLevel {
    Off = 0,
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
    Trace = 5,
}

impl DailyLogLevel {
    fn from_u32(v: u32) -> Self {
        match v {
            1 => Self::Error,
            2 => Self::Warn,
            3 => Self::Info,
            4 => Self::Debug,
            5 => Self::Trace,
            _ => Self::Off,
        }
    }
}

#[repr(C)]
struct DailyAudioData {
    bits_per_sample: u32,
    sample_rate: u32,
    num_channels: usize,
    num_audio_frames: usize,
    audio_frames: *const u8,
}

#[repr(C)]
struct DailyVideoFrame {
    buffer: *const u8,
    buffer_size: usize,
    width: i32,
    height: i32,
    timestamp_us: i64,
    color_format: *const c_char,
}

type DailyCallClientOnEventFn =
    Option<unsafe extern "C" fn(delegate: *mut c_void, event_json: *const c_char, json_len: isize)>;
type DailyCallClientOnAudioDataFn = Option<
    unsafe extern "C" fn(
        delegate: *mut c_void,
        renderer_id: u64,
        peer_id: *const c_char,
        audio_data: *const DailyAudioData,
    ),
>;
type DailyCallClientOnVideoFrameFn = Option<
    unsafe extern "C" fn(
        delegate: *mut c_void,
        renderer_id: u64,
        peer_id: *const c_char,
        frame: *const DailyVideoFrame,
    ),
>;

#[repr(C)]
struct DailyCallClientDelegateFns {
    on_event: DailyCallClientOnEventFn,
    on_audio_data: DailyCallClientOnAudioDataFn,
    on_video_frame: DailyCallClientOnVideoFrameFn,
}

#[repr(C)]
struct DailyCallClientDelegate {
    ptr: *mut c_void,
    fns: DailyCallClientDelegateFns,
}

#[repr(C)]
struct DailyContextDelegate {
    ptr: *mut c_void,
}

type GetUserMediaFn = Option<
    unsafe extern "C" fn(
        delegate: *mut c_void,
        pcf: *mut c_void,
        sig_thread: *mut c_void,
        work_thread: *mut c_void,
        net_thread: *mut c_void,
        constraints: *const c_char,
    ) -> *mut c_void,
>;
type GetDisplayMediaFn = Option<
    unsafe extern "C" fn(
        delegate: *mut c_void,
        pcf: *mut c_void,
        sig_thread: *mut c_void,
        work_thread: *mut c_void,
        net_thread: *mut c_void,
    ) -> *mut c_void,
>;
type GetEnumeratedDevicesFn = Option<unsafe extern "C" fn(delegate: *mut c_void) -> *mut c_char>;
type CreateAudioDeviceModuleFn =
    Option<unsafe extern "C" fn(delegate: *mut c_void, tqf: *mut c_void) -> *mut c_void>;
type CreateFactoryFn = Option<unsafe extern "C" fn(delegate: *mut c_void) -> *mut c_void>;
type GetAudioDeviceFn = Option<unsafe extern "C" fn(delegate: *mut c_void) -> *const c_char>;
type SetAudioDeviceFn =
    Option<unsafe extern "C" fn(delegate: *mut c_void, device_id: *const c_char)>;

#[repr(C)]
struct DailyWebRtcContextDelegateFns {
    get_user_media: GetUserMediaFn,
    get_display_media: GetDisplayMediaFn,
    get_enumerated_devices: GetEnumeratedDevicesFn,
    create_audio_device_module: CreateAudioDeviceModuleFn,
    create_video_decoder_factory: CreateFactoryFn,
    create_video_encoder_factory: CreateFactoryFn,
    create_audio_decoder_factory: CreateFactoryFn,
    create_audio_encoder_factory: CreateFactoryFn,
    get_audio_device: GetAudioDeviceFn,
    set_audio_device: SetAudioDeviceFn,
    get_ignored_network_devices: GetAudioDeviceFn,
}

#[repr(C)]
struct DailyWebRtcContextDelegate {
    ptr: *mut c_void,
    fns: DailyWebRtcContextDelegateFns,
}

#[repr(C)]
struct DailyAboutClient {
    library: *const c_char,
    version: *const c_char,
    operating_system: *const c_char,
    operating_system_version: *const c_char,
    app_package_name: *const c_char,
}

// ---------------------------------------------------------------------------
// Dynamic `libdaily_core` symbol table & singleton backing context
// ---------------------------------------------------------------------------

struct DailyCoreApi {
    _lib: Library,
    set_log_level: unsafe extern "C" fn(DailyLogLevel),
    context_create:
        unsafe extern "C" fn(DailyContextDelegate, DailyWebRtcContextDelegate, DailyAboutClient),
    string_free: unsafe extern "C" fn(*const c_char),

    create_device_manager: unsafe extern "C" fn() -> *mut c_void,
    create_audio_device_module: unsafe extern "C" fn(*mut c_void, *mut c_void) -> *mut c_void,
    device_manager_enumerated_devices: unsafe extern "C" fn(*const c_void) -> *mut c_char,
    device_manager_get_user_media: unsafe extern "C" fn(
        *mut c_void,
        *mut c_void,
        *mut c_void,
        *mut c_void,
        *mut c_void,
        *const c_char,
    ) -> *mut c_void,

    create_custom_audio_source_with_silence: unsafe extern "C" fn(i32, usize) -> *mut c_void,
    destroy_custom_audio_source: unsafe extern "C" fn(*mut c_void),
    custom_audio_source_write_frames:
        unsafe extern "C" fn(*mut c_void, *const c_void, i32, i32, usize, usize),
    create_custom_audio_track: unsafe extern "C" fn(*mut c_void) -> *const c_void,
    destroy_custom_audio_track: unsafe extern "C" fn(*mut c_void),
    custom_audio_track_id: unsafe extern "C" fn(*mut c_void) -> *const c_char,

    create_custom_video_source: unsafe extern "C" fn() -> *mut c_void,
    destroy_custom_video_source: unsafe extern "C" fn(*mut c_void),
    custom_video_source_write_frame:
        unsafe extern "C" fn(*mut c_void, *const u8, usize, i32, i32, *const c_char),
    create_custom_video_track: unsafe extern "C" fn(*mut c_void) -> *const c_void,
    destroy_custom_video_track: unsafe extern "C" fn(*mut c_void),
    custom_video_track_id: unsafe extern "C" fn(*mut c_void) -> *const c_char,

    client_create: unsafe extern "C" fn() -> *mut c_void,
    client_destroy: unsafe extern "C" fn(*mut c_void),
    client_set_delegate: unsafe extern "C" fn(*mut c_void, DailyCallClientDelegate),
    client_call_state: unsafe extern "C" fn(*mut c_void) -> DailyCallState,
    client_join:
        unsafe extern "C" fn(*mut c_void, u64, *const c_char, *const c_char, *const c_char),
    client_leave: unsafe extern "C" fn(*mut c_void, u64),
    client_set_user_name: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_send_app_message: unsafe extern "C" fn(*mut c_void, u64, *const c_char, *const c_char),
    client_set_participant_audio_renderer:
        unsafe extern "C" fn(*mut c_void, u64, u64, *const c_char, *const c_char, u32),
    client_set_participant_video_renderer:
        unsafe extern "C" fn(*mut c_void, u64, u64, *const c_char, *const c_char, *const c_char),
    client_update_inputs: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_update_publishing: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_update_subscriptions:
        unsafe extern "C" fn(*mut c_void, u64, *const c_char, *const c_char),
    client_update_subscription_profiles: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_participants: unsafe extern "C" fn(*mut c_void) -> *const c_char,
    client_start_transcription: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_stop_transcription: unsafe extern "C" fn(*mut c_void, u64),
    client_start_recording: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_stop_recording: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_start_dialout: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_stop_dialout: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_send_dtmf: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_sip_call_transfer: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_sip_refer: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
    client_stop_dialin: unsafe extern "C" fn(*mut c_void, u64, *const c_char),
}

// SAFETY: `libdaily_core` exports thread-safe C functions backed by an internal Tokio/WebRTC runtime.
unsafe impl Send for DailyCoreApi {}
unsafe impl Sync for DailyCoreApi {}

struct WebRtcDelegateCtx {
    api: *const DailyCoreApi,
    device_manager: *mut c_void,
}

unsafe extern "C" fn webrtc_create_audio_device_module_cb(
    delegate: *mut c_void,
    tqf: *mut c_void,
) -> *mut c_void {
    if delegate.is_null() {
        return ptr::null_mut();
    }
    // SAFETY: `delegate` points to a leaked `WebRtcDelegateCtx` valid for process lifetime.
    unsafe {
        let ctx = &*(delegate as *const WebRtcDelegateCtx);
        ((*ctx.api).create_audio_device_module)(ctx.device_manager, tqf)
    }
}

unsafe extern "C" fn webrtc_get_user_media_cb(
    delegate: *mut c_void,
    pcf: *mut c_void,
    sig_thread: *mut c_void,
    work_thread: *mut c_void,
    net_thread: *mut c_void,
    constraints: *const c_char,
) -> *mut c_void {
    if delegate.is_null() {
        return ptr::null_mut();
    }
    // SAFETY: `delegate` points to a leaked `WebRtcDelegateCtx` valid for process lifetime.
    unsafe {
        let ctx = &*(delegate as *const WebRtcDelegateCtx);
        ((*ctx.api).device_manager_get_user_media)(
            ctx.device_manager,
            pcf,
            sig_thread,
            work_thread,
            net_thread,
            constraints,
        )
    }
}

unsafe extern "C" fn webrtc_enumerate_devices_cb(delegate: *mut c_void) -> *mut c_char {
    if delegate.is_null() {
        return ptr::null_mut();
    }
    // SAFETY: `delegate` points to a leaked `WebRtcDelegateCtx` valid for process lifetime.
    unsafe {
        let ctx = &*(delegate as *const WebRtcDelegateCtx);
        ((*ctx.api).device_manager_enumerated_devices)(ctx.device_manager)
    }
}

unsafe extern "C" fn webrtc_get_audio_device_cb(_delegate: *mut c_void) -> *const c_char {
    EMPTY_CSTR.as_ptr().cast()
}

unsafe extern "C" fn webrtc_set_audio_device_cb(_delegate: *mut c_void, _device_id: *const c_char) {
}

impl DailyCoreApi {
    unsafe fn load(path: &str) -> Result<Self, String> {
        // SAFETY: loading shared library specified by caller/operator.
        let lib = unsafe { Library::new(path) }
            .map_err(|e| format!("dlopen libdaily_core {path:?}: {e}"))?;

        macro_rules! sym {
            ($name:literal, $ty:ty) => {{
                let s: libloading::Symbol<'_, $ty> = unsafe { lib.get($name) }.map_err(|e| {
                    format!(
                        "resolve symbol {:?} in {path:?}: {e}",
                        String::from_utf8_lossy($name)
                    )
                })?;
                *s
            }};
        }

        Ok(Self {
            set_log_level: sym!(
                b"daily_core_set_log_level\0",
                unsafe extern "C" fn(DailyLogLevel)
            ),
            context_create: sym!(
                b"daily_core_context_create\0",
                unsafe extern "C" fn(
                    DailyContextDelegate,
                    DailyWebRtcContextDelegate,
                    DailyAboutClient,
                )
            ),
            string_free: sym!(
                b"daily_core_string_free\0",
                unsafe extern "C" fn(*const c_char)
            ),
            create_device_manager: sym!(
                b"daily_core_context_create_device_manager\0",
                unsafe extern "C" fn() -> *mut c_void
            ),
            create_audio_device_module: sym!(
                b"daily_core_context_create_audio_device_module\0",
                unsafe extern "C" fn(*mut c_void, *mut c_void) -> *mut c_void
            ),
            device_manager_enumerated_devices: sym!(
                b"daily_core_context_device_manager_enumerated_devices\0",
                unsafe extern "C" fn(*const c_void) -> *mut c_char
            ),
            device_manager_get_user_media: sym!(
                b"daily_core_context_device_manager_get_user_media\0",
                unsafe extern "C" fn(
                    *mut c_void,
                    *mut c_void,
                    *mut c_void,
                    *mut c_void,
                    *mut c_void,
                    *const c_char,
                ) -> *mut c_void
            ),
            create_custom_audio_source_with_silence: sym!(
                b"daily_core_context_create_custom_audio_source_with_silence\0",
                unsafe extern "C" fn(i32, usize) -> *mut c_void
            ),
            destroy_custom_audio_source: sym!(
                b"daily_core_context_destroy_custom_audio_source\0",
                unsafe extern "C" fn(*mut c_void)
            ),
            custom_audio_source_write_frames: sym!(
                b"daily_core_context_custom_audio_source_write_frames\0",
                unsafe extern "C" fn(*mut c_void, *const c_void, i32, i32, usize, usize)
            ),
            create_custom_audio_track: sym!(
                b"daily_core_context_create_custom_audio_track\0",
                unsafe extern "C" fn(*mut c_void) -> *const c_void
            ),
            destroy_custom_audio_track: sym!(
                b"daily_core_context_destroy_custom_audio_track\0",
                unsafe extern "C" fn(*mut c_void)
            ),
            custom_audio_track_id: sym!(
                b"daily_core_context_custom_audio_track_id\0",
                unsafe extern "C" fn(*mut c_void) -> *const c_char
            ),
            create_custom_video_source: sym!(
                b"daily_core_context_create_custom_video_source\0",
                unsafe extern "C" fn() -> *mut c_void
            ),
            destroy_custom_video_source: sym!(
                b"daily_core_context_destroy_custom_video_source\0",
                unsafe extern "C" fn(*mut c_void)
            ),
            custom_video_source_write_frame: sym!(
                b"daily_core_context_custom_video_source_write_frame\0",
                unsafe extern "C" fn(*mut c_void, *const u8, usize, i32, i32, *const c_char)
            ),
            create_custom_video_track: sym!(
                b"daily_core_context_create_custom_video_track\0",
                unsafe extern "C" fn(*mut c_void) -> *const c_void
            ),
            destroy_custom_video_track: sym!(
                b"daily_core_context_destroy_custom_video_track\0",
                unsafe extern "C" fn(*mut c_void)
            ),
            custom_video_track_id: sym!(
                b"daily_core_context_custom_video_track_id\0",
                unsafe extern "C" fn(*mut c_void) -> *const c_char
            ),
            client_create: sym!(
                b"daily_core_call_client_create\0",
                unsafe extern "C" fn() -> *mut c_void
            ),
            client_destroy: sym!(
                b"daily_core_call_client_destroy\0",
                unsafe extern "C" fn(*mut c_void)
            ),
            client_set_delegate: sym!(
                b"daily_core_call_client_set_delegate\0",
                unsafe extern "C" fn(*mut c_void, DailyCallClientDelegate)
            ),
            client_call_state: sym!(
                b"daily_core_call_client_call_state\0",
                unsafe extern "C" fn(*mut c_void) -> DailyCallState
            ),
            client_join: sym!(
                b"daily_core_call_client_join\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char, *const c_char, *const c_char)
            ),
            client_leave: sym!(
                b"daily_core_call_client_leave\0",
                unsafe extern "C" fn(*mut c_void, u64)
            ),
            client_set_user_name: sym!(
                b"daily_core_call_client_set_user_name\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_send_app_message: sym!(
                b"daily_core_call_client_send_app_message\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char, *const c_char)
            ),
            client_set_participant_audio_renderer: sym!(
                b"daily_core_call_client_set_participant_audio_renderer\0",
                unsafe extern "C" fn(*mut c_void, u64, u64, *const c_char, *const c_char, u32)
            ),
            client_set_participant_video_renderer: sym!(
                b"daily_core_call_client_set_participant_video_renderer\0",
                unsafe extern "C" fn(
                    *mut c_void,
                    u64,
                    u64,
                    *const c_char,
                    *const c_char,
                    *const c_char,
                )
            ),
            client_update_inputs: sym!(
                b"daily_core_call_client_update_inputs\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_update_publishing: sym!(
                b"daily_core_call_client_update_publishing\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_update_subscriptions: sym!(
                b"daily_core_call_client_update_subscriptions\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char, *const c_char)
            ),
            client_update_subscription_profiles: sym!(
                b"daily_core_call_client_update_subscription_profiles\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_participants: sym!(
                b"daily_core_call_client_participants\0",
                unsafe extern "C" fn(*mut c_void) -> *const c_char
            ),
            client_start_transcription: sym!(
                b"daily_core_call_client_start_transcription\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_stop_transcription: sym!(
                b"daily_core_call_client_stop_transcription\0",
                unsafe extern "C" fn(*mut c_void, u64)
            ),
            client_start_recording: sym!(
                b"daily_core_call_client_start_recording\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_stop_recording: sym!(
                b"daily_core_call_client_stop_recording\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_start_dialout: sym!(
                b"daily_core_call_client_start_dialout\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_stop_dialout: sym!(
                b"daily_core_call_client_stop_dialout\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_send_dtmf: sym!(
                b"daily_core_call_client_send_dtmf\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_sip_call_transfer: sym!(
                b"daily_core_call_client_sip_call_transfer\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_sip_refer: sym!(
                b"daily_core_call_client_sip_refer\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            client_stop_dialin: sym!(
                b"daily_core_call_client_stop_dialin\0",
                unsafe extern "C" fn(*mut c_void, u64, *const c_char)
            ),
            _lib: lib,
        })
    }

    unsafe fn take_owned_string(&self, ptr: *const c_char) -> String {
        if ptr.is_null() {
            return String::new();
        }
        // SAFETY: `ptr` is a NUL-terminated string allocated by `libdaily_core`.
        let out = unsafe { CStr::from_ptr(ptr) }
            .to_string_lossy()
            .into_owned();
        // SAFETY: freeing string owned by caller per `daily_core.h`.
        unsafe {
            (self.string_free)(ptr);
        }
        out
    }
}

static GLOBAL_RUNTIME: OnceLock<Mutex<Option<&'static DailyCoreApi>>> = OnceLock::new();

fn ensure_global_runtime(
    lib_path: &str,
    log_level: DailyLogLevel,
) -> Result<&'static DailyCoreApi, String> {
    let cell = GLOBAL_RUNTIME.get_or_init(|| Mutex::new(None));
    let mut guard = cell
        .lock()
        .map_err(|_| "daily core runtime lock poisoned".to_string())?;
    if let Some(api) = *guard {
        return Ok(api);
    }

    // SAFETY: loading `libdaily_core` and creating its singleton backing context once.
    let api: &'static DailyCoreApi = Box::leak(Box::new(unsafe { DailyCoreApi::load(lib_path)? }));
    unsafe {
        (api.set_log_level)(log_level);
        let device_manager = (api.create_device_manager)();
        let delegate_ctx = Box::into_raw(Box::new(WebRtcDelegateCtx {
            api: api as *const DailyCoreApi,
            device_manager,
        }));
        let ctx_delegate = DailyContextDelegate {
            ptr: ptr::null_mut(),
        };
        let webrtc_delegate = DailyWebRtcContextDelegate {
            ptr: delegate_ctx.cast(),
            fns: DailyWebRtcContextDelegateFns {
                get_user_media: Some(webrtc_get_user_media_cb),
                get_display_media: None,
                get_enumerated_devices: Some(webrtc_enumerate_devices_cb),
                create_audio_device_module: Some(webrtc_create_audio_device_module_cb),
                create_video_decoder_factory: None,
                create_video_encoder_factory: None,
                create_audio_decoder_factory: None,
                create_audio_encoder_factory: None,
                get_audio_device: Some(webrtc_get_audio_device_cb),
                set_audio_device: Some(webrtc_set_audio_device_cb),
                get_ignored_network_devices: None,
            },
        };
        let about = DailyAboutClient {
            library: DAILY_ABOUT_LIBRARY.as_ptr().cast(),
            version: DAILY_ABOUT_VERSION.as_ptr().cast(),
            operating_system: ptr::null(),
            operating_system_version: ptr::null(),
            app_package_name: ptr::null(),
        };
        (api.context_create)(ctx_delegate, webrtc_delegate, about);
    }

    *guard = Some(api);
    Ok(api)
}

// ---------------------------------------------------------------------------
// Thread-safe event queue & session callbacks
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct InboundEvent {
    kind: u8,
    meta: u64,
    payload: Vec<u8>,
}

struct EventQueue {
    state: Mutex<(VecDeque<InboundEvent>, bool)>,
    cv: Condvar,
    active: AtomicBool,
}

impl EventQueue {
    fn new() -> Self {
        Self {
            state: Mutex::new((VecDeque::new(), false)),
            cv: Condvar::new(),
            active: AtomicBool::new(true),
        }
    }

    fn push(&self, ev: InboundEvent) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let Ok(mut guard) = self.state.lock() else {
            return;
        };
        if guard.1 {
            return;
        }
        if guard.0.len() >= MAX_EVENT_QUEUE {
            guard.0.pop_front();
        }
        guard.0.push_back(ev);
        self.cv.notify_one();
    }

    fn close(&self) {
        self.active.store(false, Ordering::Release);
        if let Ok(mut guard) = self.state.lock() {
            guard.1 = true;
            self.cv.notify_all();
        }
    }

    fn poll(&self, timeout_ms: u32) -> PollOutcome {
        let Ok(mut guard) = self.state.lock() else {
            return PollOutcome::Closed;
        };
        if let Some(ev) = guard.0.pop_front() {
            return PollOutcome::Event(ev);
        }
        if guard.1 {
            return PollOutcome::Closed;
        }
        if timeout_ms == 0 {
            return PollOutcome::Timeout;
        }
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let Ok((mut guard, _)) = self
            .cv
            .wait_timeout_while(guard, timeout, |s| s.0.is_empty() && !s.1)
        else {
            return PollOutcome::Closed;
        };
        if let Some(ev) = guard.0.pop_front() {
            PollOutcome::Event(ev)
        } else if guard.1 {
            PollOutcome::Closed
        } else {
            PollOutcome::Timeout
        }
    }
}

enum PollOutcome {
    Event(InboundEvent),
    Timeout,
    Closed,
}

unsafe extern "C" fn client_on_event_cb(
    delegate: *mut c_void,
    event_json: *const c_char,
    json_len: isize,
) {
    if delegate.is_null() || event_json.is_null() {
        return;
    }
    let _ = std::panic::catch_unwind(|| {
        // SAFETY: `delegate` is a valid `Arc<EventQueue>` raw pointer while callback is active.
        let queue = unsafe { &*(delegate as *const EventQueue) };
        let bytes = if json_len > 0 {
            // SAFETY: `event_json` is valid for `json_len` bytes per `daily_core.h`.
            unsafe { std::slice::from_raw_parts(event_json.cast::<u8>(), json_len as usize) }
        } else {
            // SAFETY: fallback to NUL-terminated C string.
            unsafe { CStr::from_ptr(event_json) }.to_bytes()
        };
        queue.push(InboundEvent {
            kind: EVENT_JSON,
            meta: 0,
            payload: bytes.to_vec(),
        });
    });
}

unsafe extern "C" fn client_on_audio_data_cb(
    delegate: *mut c_void,
    _renderer_id: u64,
    peer_id: *const c_char,
    audio_data: *const DailyAudioData,
) {
    if delegate.is_null() || audio_data.is_null() {
        return;
    }
    let _ = std::panic::catch_unwind(|| {
        // SAFETY: pointers are valid for the duration of this callback per `daily_core.h`.
        let queue = unsafe { &*(delegate as *const EventQueue) };
        let data = unsafe { &*audio_data };
        if data.audio_frames.is_null() || data.num_audio_frames == 0 {
            return;
        }
        let peer_bytes = if peer_id.is_null() {
            &[][..]
        } else {
            unsafe { CStr::from_ptr(peer_id) }.to_bytes()
        };
        let bytes_per_sample = (data.bits_per_sample as usize / 8).max(2);
        let pcm_len = data
            .num_audio_frames
            .saturating_mul(data.num_channels.max(1))
            .saturating_mul(bytes_per_sample);
        let pcm = unsafe { std::slice::from_raw_parts(data.audio_frames, pcm_len) };

        let peer_len = peer_bytes.len().min(u16::MAX as usize);
        let mut payload = Vec::with_capacity(2 + peer_len + pcm.len());
        payload.extend_from_slice(&(peer_len as u16).to_le_bytes());
        payload.extend_from_slice(&peer_bytes[..peer_len]);
        payload.extend_from_slice(pcm);

        let meta = (u64::from(data.sample_rate) << 16) | ((data.num_channels as u64) & 0xFFFF);
        queue.push(InboundEvent {
            kind: EVENT_AUDIO,
            meta,
            payload,
        });
    });
}

unsafe extern "C" fn client_on_video_frame_cb(
    delegate: *mut c_void,
    _renderer_id: u64,
    peer_id: *const c_char,
    frame: *const DailyVideoFrame,
) {
    if delegate.is_null() || frame.is_null() {
        return;
    }
    let _ = std::panic::catch_unwind(|| {
        // SAFETY: pointers are valid for the duration of this callback per `daily_core.h`.
        let queue = unsafe { &*(delegate as *const EventQueue) };
        let vf = unsafe { &*frame };
        if vf.buffer.is_null() || vf.buffer_size == 0 {
            return;
        }
        let peer_bytes = if peer_id.is_null() {
            &[][..]
        } else {
            unsafe { CStr::from_ptr(peer_id) }.to_bytes()
        };
        let fmt_bytes = if vf.color_format.is_null() {
            b"I420".as_slice()
        } else {
            unsafe { CStr::from_ptr(vf.color_format) }.to_bytes()
        };
        let img = unsafe { std::slice::from_raw_parts(vf.buffer, vf.buffer_size) };

        let peer_len = peer_bytes.len().min(u16::MAX as usize);
        let fmt_len = fmt_bytes.len().min(u16::MAX as usize);
        let mut payload = Vec::with_capacity(4 + peer_len + fmt_len + img.len());
        payload.extend_from_slice(&(peer_len as u16).to_le_bytes());
        payload.extend_from_slice(&peer_bytes[..peer_len]);
        payload.extend_from_slice(&(fmt_len as u16).to_le_bytes());
        payload.extend_from_slice(&fmt_bytes[..fmt_len]);
        payload.extend_from_slice(img);

        let w = (vf.width.max(0) as u64) & 0xFFFF;
        let h = (vf.height.max(0) as u64) & 0xFFFF;
        let meta = (w << 16) | h;
        queue.push(InboundEvent {
            kind: EVENT_VIDEO,
            meta,
            payload,
        });
    });
}

// ---------------------------------------------------------------------------
// Session configuration, command multiplexer, and safe `DailyCoreSession`
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfig {
    pub daily_core_lib_path: String,
    #[serde(default = "default_sample_rate")]
    pub sample_rate: u32,
    #[serde(default = "default_channels")]
    pub channels: u32,
    #[serde(default)]
    pub enable_video: bool,
    #[serde(default)]
    pub log_level: u32,
}

fn default_sample_rate() -> u32 {
    16_000
}

fn default_channels() -> u32 {
    1
}

#[derive(Debug, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
enum SessionCommand {
    Join {
        url: String,
        #[serde(default)]
        token: Option<String>,
        #[serde(default)]
        client_settings: Option<serde_json::Value>,
    },
    Leave,
    SetUserName {
        name: String,
    },
    SendAppMessage {
        message: serde_json::Value,
        #[serde(default)]
        participant: Option<String>,
    },
    SetParticipantAudioRenderer {
        #[serde(default)]
        renderer_id: u64,
        participant_id: String,
        #[serde(default = "default_audio_source")]
        audio_source: String,
        #[serde(default = "default_sample_rate")]
        sample_rate: u32,
    },
    SetParticipantVideoRenderer {
        #[serde(default)]
        renderer_id: u64,
        participant_id: String,
        #[serde(default = "default_video_source")]
        video_source: String,
        #[serde(default = "default_color_format")]
        color_format: String,
    },
    UpdateInputs {
        settings: serde_json::Value,
    },
    UpdatePublishing {
        settings: serde_json::Value,
    },
    UpdateSubscriptions {
        #[serde(default)]
        participants: Option<serde_json::Value>,
        #[serde(default)]
        profiles: Option<serde_json::Value>,
    },
    UpdateSubscriptionProfiles {
        profiles: serde_json::Value,
    },
    StartTranscription {
        #[serde(default)]
        properties: Option<serde_json::Value>,
    },
    StopTranscription,
    StartRecording {
        #[serde(default)]
        properties: Option<serde_json::Value>,
    },
    StopRecording {
        #[serde(default)]
        stream_id: Option<String>,
    },
    StartDialout {
        properties: serde_json::Value,
    },
    StopDialout {
        participant_id: String,
    },
    SendDtmf {
        properties: serde_json::Value,
    },
    SipCallTransfer {
        properties: serde_json::Value,
    },
    SipRefer {
        properties: serde_json::Value,
    },
    StopDialin {
        #[serde(default)]
        properties: Option<serde_json::Value>,
    },
}

fn default_audio_source() -> String {
    "microphone".to_string()
}

fn default_video_source() -> String {
    "camera".to_string()
}

fn default_color_format() -> String {
    "RGB".to_string()
}

/// Live `libdaily_core` session owning one `DailyRawCallClient`, its custom
/// audio/video tracks, and its inbound event/media queue.
pub struct DailyCoreSession {
    api: &'static DailyCoreApi,
    client: *mut c_void,
    audio_source: *mut c_void,
    audio_track: *mut c_void,
    video_source: *mut c_void,
    video_track: *mut c_void,
    track_ids_json: String,
    queue: Arc<EventQueue>,
    queue_raw: *const EventQueue,
    next_req_id: AtomicU64,
}

// SAFETY: `DailyCoreSession` accesses `libdaily_core` through its thread-safe C API.
unsafe impl Send for DailyCoreSession {}
unsafe impl Sync for DailyCoreSession {}

impl DailyCoreSession {
    pub fn new(cfg: SessionConfig) -> Result<Self, String> {
        if cfg.daily_core_lib_path.trim().is_empty() {
            return Err("dailyCoreLibPath is required".to_string());
        }
        let sample_rate = if cfg.sample_rate == 0 {
            default_sample_rate()
        } else {
            cfg.sample_rate
        };
        let channels = if cfg.channels == 0 {
            default_channels()
        } else {
            cfg.channels
        };

        let api = ensure_global_runtime(
            &cfg.daily_core_lib_path,
            DailyLogLevel::from_u32(cfg.log_level),
        )?;

        let queue = Arc::new(EventQueue::new());
        let queue_raw = Arc::into_raw(Arc::clone(&queue));

        // SAFETY: `api` has an initialized backing context.
        let (client, audio_source, audio_track, mic_id, video_source, video_track, cam_id) = unsafe {
            let client = (api.client_create)();
            if client.is_null() {
                drop(Arc::from_raw(queue_raw));
                return Err("daily_core_call_client_create returned null".to_string());
            }

            let delegate = DailyCallClientDelegate {
                ptr: queue_raw.cast_mut().cast(),
                fns: DailyCallClientDelegateFns {
                    on_event: Some(client_on_event_cb),
                    on_audio_data: Some(client_on_audio_data_cb),
                    on_video_frame: Some(client_on_video_frame_cb),
                },
            };
            (api.client_set_delegate)(client, delegate);

            let audio_source = (api.create_custom_audio_source_with_silence)(
                sample_rate as i32,
                channels as usize,
            );
            let (audio_track, mic_id) = if audio_source.is_null() {
                (ptr::null_mut(), String::new())
            } else {
                let track = (api.create_custom_audio_track)(audio_source).cast_mut();
                let id = if track.is_null() {
                    String::new()
                } else {
                    api.take_owned_string((api.custom_audio_track_id)(track))
                };
                (track, id)
            };

            let (video_source, video_track, cam_id) = if cfg.enable_video {
                let vs = (api.create_custom_video_source)();
                if vs.is_null() {
                    (ptr::null_mut(), ptr::null_mut(), String::new())
                } else {
                    let vt = (api.create_custom_video_track)(vs).cast_mut();
                    let id = if vt.is_null() {
                        String::new()
                    } else {
                        api.take_owned_string((api.custom_video_track_id)(vt))
                    };
                    (vs, vt, id)
                }
            } else {
                (ptr::null_mut(), ptr::null_mut(), String::new())
            };

            (
                client,
                audio_source,
                audio_track,
                mic_id,
                video_source,
                video_track,
                cam_id,
            )
        };

        let track_ids_json = serde_json::json!({
            "microphoneTrackId": mic_id,
            "cameraTrackId": cam_id,
        })
        .to_string();

        Ok(Self {
            api,
            client,
            audio_source,
            audio_track,
            video_source,
            video_track,
            track_ids_json,
            queue,
            queue_raw,
            next_req_id: AtomicU64::new(1),
        })
    }

    pub fn call_state(&self) -> DailyCallState {
        // SAFETY: `self.client` is valid until `Drop`.
        unsafe { (self.api.client_call_state)(self.client) }
    }

    pub fn track_ids_json(&self) -> &str {
        &self.track_ids_json
    }

    pub fn participants_json(&self) -> String {
        // SAFETY: `self.client` is valid until `Drop`.
        unsafe {
            let ptr = (self.api.client_participants)(self.client);
            self.api.take_owned_string(ptr)
        }
    }

    pub fn write_audio(&self, pcm: &[u8], sample_rate: u32, channels: u32) -> Result<(), String> {
        if self.audio_source.is_null() {
            return Err("custom audio source not initialized".to_string());
        }
        let ch = channels.max(1) as usize;
        let bytes_per_frame = ch * 2;
        if pcm.is_empty() || bytes_per_frame == 0 {
            return Ok(());
        }
        let num_frames = pcm.len() / bytes_per_frame;
        if num_frames == 0 {
            return Ok(());
        }
        // SAFETY: `audio_source` is valid and `pcm` has at least `num_frames * ch * 2` bytes.
        unsafe {
            (self.api.custom_audio_source_write_frames)(
                self.audio_source,
                pcm.as_ptr().cast(),
                16,
                sample_rate as i32,
                ch,
                num_frames,
            );
        }
        Ok(())
    }

    pub fn write_video(
        &self,
        data: &[u8],
        width: u32,
        height: u32,
        fmt_code: u32,
    ) -> Result<(), String> {
        if self.video_source.is_null() {
            return Err("custom video source not enabled".to_string());
        }
        let fmt: &[u8] = match fmt_code {
            1 => b"RGBA\0",
            2 => b"I420\0",
            3 => b"BGRA\0",
            _ => b"RGB\0",
        };
        // SAFETY: `video_source` is valid and `fmt` is a static NUL-terminated ASCII string.
        unsafe {
            (self.api.custom_video_source_write_frame)(
                self.video_source,
                data.as_ptr(),
                data.len(),
                width as i32,
                height as i32,
                fmt.as_ptr().cast(),
            );
        }
        Ok(())
    }

    pub fn execute_command(&self, cmd_bytes: &[u8]) -> Result<u64, String> {
        let cmd: SessionCommand =
            serde_json::from_slice(cmd_bytes).map_err(|e| format!("parse command json: {e}"))?;
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);

        // SAFETY: all CStrings live through the synchronous FFI call; `self.client` is valid.
        unsafe {
            match cmd {
                SessionCommand::Join {
                    url,
                    token,
                    client_settings,
                } => {
                    let c_url = to_cstr(&url)?;
                    let c_token = opt_cstr(token.as_deref())?;
                    let c_settings = opt_json_cstr(client_settings.as_ref())?;
                    (self.api.client_join)(
                        self.client,
                        req_id,
                        c_url.as_ptr(),
                        c_token.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                        c_settings.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    );
                }
                SessionCommand::Leave => {
                    (self.api.client_leave)(self.client, req_id);
                }
                SessionCommand::SetUserName { name } => {
                    let c_name = to_cstr(&name)?;
                    (self.api.client_set_user_name)(self.client, req_id, c_name.as_ptr());
                }
                SessionCommand::SendAppMessage {
                    message,
                    participant,
                } => {
                    let c_msg = json_cstr(&message)?;
                    let c_part = opt_cstr(participant.as_deref())?;
                    (self.api.client_send_app_message)(
                        self.client,
                        req_id,
                        c_msg.as_ptr(),
                        c_part.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    );
                }
                SessionCommand::SetParticipantAudioRenderer {
                    renderer_id,
                    participant_id,
                    audio_source,
                    sample_rate,
                } => {
                    let c_part = to_cstr(&participant_id)?;
                    let c_src = to_cstr(&audio_source)?;
                    (self.api.client_set_participant_audio_renderer)(
                        self.client,
                        req_id,
                        renderer_id,
                        c_part.as_ptr(),
                        c_src.as_ptr(),
                        sample_rate,
                    );
                }
                SessionCommand::SetParticipantVideoRenderer {
                    renderer_id,
                    participant_id,
                    video_source,
                    color_format,
                } => {
                    let c_part = to_cstr(&participant_id)?;
                    let c_src = to_cstr(&video_source)?;
                    let c_fmt = to_cstr(&color_format)?;
                    (self.api.client_set_participant_video_renderer)(
                        self.client,
                        req_id,
                        renderer_id,
                        c_part.as_ptr(),
                        c_src.as_ptr(),
                        c_fmt.as_ptr(),
                    );
                }
                SessionCommand::UpdateInputs { settings } => {
                    let c_val = json_cstr(&settings)?;
                    (self.api.client_update_inputs)(self.client, req_id, c_val.as_ptr());
                }
                SessionCommand::UpdatePublishing { settings } => {
                    let c_val = json_cstr(&settings)?;
                    (self.api.client_update_publishing)(self.client, req_id, c_val.as_ptr());
                }
                SessionCommand::UpdateSubscriptions {
                    participants,
                    profiles,
                } => {
                    let c_p = opt_json_cstr(participants.as_ref())?;
                    let c_prof = opt_json_cstr(profiles.as_ref())?;
                    (self.api.client_update_subscriptions)(
                        self.client,
                        req_id,
                        c_p.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                        c_prof.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    );
                }
                SessionCommand::UpdateSubscriptionProfiles { profiles } => {
                    let c_prof = json_cstr(&profiles)?;
                    (self.api.client_update_subscription_profiles)(
                        self.client,
                        req_id,
                        c_prof.as_ptr(),
                    );
                }
                SessionCommand::StartTranscription { properties } => {
                    let c_props = opt_json_cstr(properties.as_ref())?;
                    (self.api.client_start_transcription)(
                        self.client,
                        req_id,
                        c_props.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    );
                }
                SessionCommand::StopTranscription => {
                    (self.api.client_stop_transcription)(self.client, req_id);
                }
                SessionCommand::StartRecording { properties } => {
                    let c_props = opt_json_cstr(properties.as_ref())?;
                    (self.api.client_start_recording)(
                        self.client,
                        req_id,
                        c_props.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    );
                }
                SessionCommand::StopRecording { stream_id } => {
                    let c_id = opt_cstr(stream_id.as_deref())?;
                    (self.api.client_stop_recording)(
                        self.client,
                        req_id,
                        c_id.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    );
                }
                SessionCommand::StartDialout { properties } => {
                    let c_props = json_cstr(&properties)?;
                    (self.api.client_start_dialout)(self.client, req_id, c_props.as_ptr());
                }
                SessionCommand::StopDialout { participant_id } => {
                    let c_part = to_cstr(&participant_id)?;
                    (self.api.client_stop_dialout)(self.client, req_id, c_part.as_ptr());
                }
                SessionCommand::SendDtmf { properties } => {
                    let c_props = json_cstr(&properties)?;
                    (self.api.client_send_dtmf)(self.client, req_id, c_props.as_ptr());
                }
                SessionCommand::SipCallTransfer { properties } => {
                    let c_props = json_cstr(&properties)?;
                    (self.api.client_sip_call_transfer)(self.client, req_id, c_props.as_ptr());
                }
                SessionCommand::SipRefer { properties } => {
                    let c_props = json_cstr(&properties)?;
                    (self.api.client_sip_refer)(self.client, req_id, c_props.as_ptr());
                }
                SessionCommand::StopDialin { properties } => {
                    let c_props = opt_json_cstr(properties.as_ref())?;
                    (self.api.client_stop_dialin)(
                        self.client,
                        req_id,
                        c_props.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    );
                }
            }
        }
        Ok(req_id)
    }

    fn poll_event(&self, timeout_ms: u32) -> PollOutcome {
        self.queue.poll(timeout_ms)
    }
}

impl Drop for DailyCoreSession {
    fn drop(&mut self) {
        self.queue.close();
        // SAFETY: destroy client first so callbacks stop firing before freeing custom tracks & queue ref.
        unsafe {
            if !self.client.is_null() {
                (self.api.client_destroy)(self.client);
                self.client = ptr::null_mut();
            }
            if !self.audio_track.is_null() {
                (self.api.destroy_custom_audio_track)(self.audio_track);
                self.audio_track = ptr::null_mut();
            }
            if !self.audio_source.is_null() {
                (self.api.destroy_custom_audio_source)(self.audio_source);
                self.audio_source = ptr::null_mut();
            }
            if !self.video_track.is_null() {
                (self.api.destroy_custom_video_track)(self.video_track);
                self.video_track = ptr::null_mut();
            }
            if !self.video_source.is_null() {
                (self.api.destroy_custom_video_source)(self.video_source);
                self.video_source = ptr::null_mut();
            }
            if !self.queue_raw.is_null() {
                drop(Arc::from_raw(self.queue_raw));
                self.queue_raw = ptr::null();
            }
        }
    }
}

fn to_cstr(s: &str) -> Result<CString, String> {
    CString::new(s).map_err(|e| format!("invalid C string: {e}"))
}

fn opt_cstr(s: Option<&str>) -> Result<Option<CString>, String> {
    match s {
        Some(v) if !v.is_empty() => Ok(Some(to_cstr(v)?)),
        _ => Ok(None),
    }
}

fn json_cstr(v: &serde_json::Value) -> Result<CString, String> {
    to_cstr(&v.to_string())
}

fn opt_json_cstr(v: Option<&serde_json::Value>) -> Result<Option<CString>, String> {
    match v {
        Some(val) if !val.is_null() => Ok(Some(json_cstr(val)?)),
        _ => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// Flat C-ABI FFI surface (loaded by Go via zero-CGO purego; <= 6 args each)
// ---------------------------------------------------------------------------

#[unsafe(no_mangle)]
pub extern "C" fn pipego_daily_abi_version() -> u32 {
    ABI_VERSION
}

/// Creates a new `DailyCoreSession` from a UTF-8 JSON `SessionConfig`.
///
/// # Safety
/// `cfg_ptr` must be readable for `cfg_len` bytes when `cfg_len > 0`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_session_new(
    cfg_ptr: *const u8,
    cfg_len: usize,
) -> *mut DailyCoreSession {
    let result = std::panic::catch_unwind(|| {
        if cfg_ptr.is_null() || cfg_len == 0 {
            return None;
        }
        // SAFETY: caller guarantees `cfg_ptr` is readable for `cfg_len` bytes.
        let bytes = unsafe { std::slice::from_raw_parts(cfg_ptr, cfg_len) };
        let cfg: SessionConfig = serde_json::from_slice(bytes).ok()?;
        let session = DailyCoreSession::new(cfg).ok()?;
        Some(Box::into_raw(Box::new(session)))
    });
    match result {
        Ok(Some(ptr)) => ptr,
        _ => ptr::null_mut(),
    }
}

/// Destroys a `DailyCoreSession`.
///
/// # Safety
/// `handle` must be null or a live pointer returned by `pipego_daily_session_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_session_free(handle: *mut DailyCoreSession) {
    if handle.is_null() {
        return;
    }
    let _ = std::panic::catch_unwind(|| {
        // SAFETY: caller transfers ownership back from `Box::into_raw`.
        unsafe {
            drop(Box::from_raw(handle));
        }
    });
}

/// Returns the current `DailyCallState` as `0..4`, or `-1` on error.
///
/// # Safety
/// `handle` must be a valid session pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_call_state(handle: *mut DailyCoreSession) -> i32 {
    if handle.is_null() {
        return -1;
    }
    std::panic::catch_unwind(|| {
        // SAFETY: `handle` is valid for the duration of this call.
        let session = unsafe { &*handle };
        session.call_state() as i32
    })
    .unwrap_or(-1)
}

/// Copies `{"microphoneTrackId":"...","cameraTrackId":"..."}` into `buf_ptr`.
///
/// # Safety
/// `handle` must be valid and `buf_ptr` writable for `buf_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_track_ids(
    handle: *mut DailyCoreSession,
    buf_ptr: *mut u8,
    buf_cap: usize,
) -> i32 {
    if handle.is_null() || buf_ptr.is_null() {
        return -1;
    }
    std::panic::catch_unwind(|| {
        // SAFETY: `handle` is valid for the duration of this call.
        let session = unsafe { &*handle };
        let raw = session.track_ids_json().as_bytes();
        if raw.len() > buf_cap || raw.len() > i32::MAX as usize {
            return -1;
        }
        // SAFETY: `buf_ptr` is writable for `buf_cap >= raw.len()` bytes.
        let out = unsafe { std::slice::from_raw_parts_mut(buf_ptr, raw.len()) };
        out.copy_from_slice(raw);
        raw.len() as i32
    })
    .unwrap_or(-1)
}

/// Copies the JSON snapshot from `daily_core_call_client_participants` into `buf_ptr`.
///
/// # Safety
/// `handle` must be valid and `buf_ptr` writable for `buf_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_participants_json(
    handle: *mut DailyCoreSession,
    buf_ptr: *mut u8,
    buf_cap: usize,
) -> i32 {
    if handle.is_null() || buf_ptr.is_null() {
        return -1;
    }
    std::panic::catch_unwind(|| {
        // SAFETY: `handle` is valid for the duration of this call.
        let session = unsafe { &*handle };
        let raw = session.participants_json();
        let bytes = raw.as_bytes();
        if bytes.len() > buf_cap || bytes.len() > i32::MAX as usize {
            return -1;
        }
        // SAFETY: `buf_ptr` is writable for `buf_cap >= bytes.len()` bytes.
        let out = unsafe { std::slice::from_raw_parts_mut(buf_ptr, bytes.len()) };
        out.copy_from_slice(bytes);
        bytes.len() as i32
    })
    .unwrap_or(-1)
}

/// Executes a JSON control command (`join`, `leave`, `send_app_message`, etc.).
/// Returns `request_id > 0` on success, or `-1` on error.
///
/// # Safety
/// `handle` must be valid and `cmd_ptr` readable for `cmd_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_command(
    handle: *mut DailyCoreSession,
    cmd_ptr: *const u8,
    cmd_len: usize,
) -> i64 {
    if handle.is_null() || cmd_ptr.is_null() || cmd_len == 0 {
        return -1;
    }
    std::panic::catch_unwind(|| {
        // SAFETY: `handle` is valid and `cmd_ptr` is readable for `cmd_len` bytes.
        let session = unsafe { &*handle };
        let bytes = unsafe { std::slice::from_raw_parts(cmd_ptr, cmd_len) };
        match session.execute_command(bytes) {
            Ok(id) => id as i64,
            Err(_) => -1,
        }
    })
    .unwrap_or(-1)
}

/// Writes PCM16 audio frames to the session's custom microphone audio source.
/// Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` must be valid and `pcm_ptr` readable for `pcm_len` bytes when `pcm_len > 0`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_write_audio(
    handle: *mut DailyCoreSession,
    pcm_ptr: *const u8,
    pcm_len: usize,
    sample_rate: u32,
    channels: u32,
) -> i32 {
    if handle.is_null() || (pcm_len > 0 && pcm_ptr.is_null()) {
        return -1;
    }
    std::panic::catch_unwind(|| {
        // SAFETY: `handle` is valid and `pcm_ptr` is readable for `pcm_len` bytes.
        let session = unsafe { &*handle };
        let pcm = if pcm_len == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(pcm_ptr, pcm_len) }
        };
        match session.write_audio(pcm, sample_rate, channels) {
            Ok(()) => 0,
            Err(_) => -1,
        }
    })
    .unwrap_or(-1)
}

/// Writes a video frame to the session's custom camera video source.
/// Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` must be valid and `data_ptr` readable for `data_len` bytes when `data_len > 0`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_write_video(
    handle: *mut DailyCoreSession,
    data_ptr: *const u8,
    data_len: usize,
    width: u32,
    height: u32,
    fmt_code: u32,
) -> i32 {
    if handle.is_null() || (data_len > 0 && data_ptr.is_null()) {
        return -1;
    }
    std::panic::catch_unwind(|| {
        // SAFETY: `handle` is valid and `data_ptr` is readable for `data_len` bytes.
        let session = unsafe { &*handle };
        let data = if data_len == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(data_ptr, data_len) }
        };
        match session.write_video(data, width, height, fmt_code) {
            Ok(()) => 0,
            Err(_) => -1,
        }
    })
    .unwrap_or(-1)
}

/// Polls for the next inbound event (`EVENT_JSON`, `EVENT_AUDIO`, or `EVENT_VIDEO`).
/// Returns `> 0` bytes written, `0` on timeout, or `-1` on closed/error.
///
/// # Safety
/// `handle` must be valid; `kind_out`, `meta_out`, and `buf_ptr` (for `buf_cap` bytes) must be writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_daily_poll_event(
    handle: *mut DailyCoreSession,
    kind_out: *mut u8,
    meta_out: *mut u64,
    buf_ptr: *mut u8,
    buf_cap: usize,
    timeout_ms: u32,
) -> i32 {
    if handle.is_null() || kind_out.is_null() || meta_out.is_null() || buf_ptr.is_null() {
        return -1;
    }
    std::panic::catch_unwind(|| {
        // SAFETY: caller provides writable out pointers.
        unsafe {
            *kind_out = 0;
            *meta_out = 0;
        }
        // SAFETY: `handle` is valid for the duration of this call.
        let session = unsafe { &*handle };
        match session.poll_event(timeout_ms) {
            PollOutcome::Timeout => 0,
            PollOutcome::Closed => -1,
            PollOutcome::Event(ev) => {
                if ev.payload.len() > buf_cap || ev.payload.len() > i32::MAX as usize {
                    return -1;
                }
                // SAFETY: caller provides writable out pointers and `buf_ptr` of `buf_cap >= ev.payload.len()`.
                unsafe {
                    *kind_out = ev.kind;
                    *meta_out = ev.meta;
                    if !ev.payload.is_empty() {
                        let out = std::slice::from_raw_parts_mut(buf_ptr, ev.payload.len());
                        out.copy_from_slice(&ev.payload);
                    }
                }
                ev.payload.len() as i32
            }
        }
    })
    .unwrap_or(-1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_queue_delivers_and_closes_cleanly() {
        let q = EventQueue::new();
        q.push(InboundEvent {
            kind: EVENT_JSON,
            meta: 0,
            payload: br#"{"action":"participant-joined"}"#.to_vec(),
        });
        match q.poll(50) {
            PollOutcome::Event(ev) => {
                assert_eq!(ev.kind, EVENT_JSON);
                assert_eq!(ev.payload, br#"{"action":"participant-joined"}"#);
            }
            _ => panic!("expected queued event"),
        }
        assert!(matches!(q.poll(0), PollOutcome::Timeout));
        q.close();
        assert!(matches!(q.poll(0), PollOutcome::Closed));
    }

    #[test]
    fn real_daily_core_session_lifecycle_when_configured() {
        let Ok(lib_path) = std::env::var("PIPEGO_DAILY_CORE_LIB_PATH") else {
            return;
        };
        let session = DailyCoreSession::new(SessionConfig {
            daily_core_lib_path: lib_path,
            sample_rate: 16_000,
            channels: 1,
            enable_video: true,
            log_level: 0,
        })
        .expect("create real DailyCoreSession");

        assert_eq!(session.call_state(), DailyCallState::Initialized);

        let ids: serde_json::Value =
            serde_json::from_str(session.track_ids_json()).expect("valid track_ids_json");
        assert!(
            !ids["microphoneTrackId"].as_str().unwrap_or("").is_empty(),
            "expected non-empty custom microphoneTrackId: {ids}"
        );
        assert!(
            !ids["cameraTrackId"].as_str().unwrap_or("").is_empty(),
            "expected non-empty custom cameraTrackId: {ids}"
        );

        let participants = session.participants_json();
        assert!(
            !participants.is_empty(),
            "expected non-empty participants json"
        );

        // Write 10ms of silence (160 samples * 2 bytes = 320 bytes) to the real custom audio source.
        session
            .write_audio(&[0u8; 320], 16_000, 1)
            .expect("write_audio to real daily_core");
    }
}
