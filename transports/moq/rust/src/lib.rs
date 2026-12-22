//! Standard MoQ-Lite / IETF MoQ + Hang bridge for PipeGo.
//!
//! Exposes a panic-safe C-ABI (`cdylib`) loaded by Go via zero-CGO `purego`.
//! Publishes a standard `hang::Catalog` (`catalog.json`) declaring an Opus
//! audio track (`audio/data`) and a streaming JSON transcript track
//! (`transcript.json.z`, `mode: "stream"`), interoperating directly with
//! `@pipecat-ai/moq-transport` and `@moq/hang` browser clients.

use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use hang::Catalog;
use hang::catalog::{AudioCodec, AudioConfig, JsonConfig, Mode, PRIORITY};
use hang::container::{Frame as HangFrame, track_info as hang_track_info};
use moq_net::{Timestamp, broadcast, frame, group, origin, track};
use serde::Deserialize;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use url::Url;

/// C-ABI version returned by `pipego_moq_abi_version`.
pub const ABI_VERSION: u32 = 1;

/// Inbound event kind: decoded `hang::container::Frame` audio payload.
pub const EVENT_AUDIO: u8 = 1;

/// Inbound event kind: deduplicated `transcript.json.z` JSON record.
pub const EVENT_TRANSCRIPT: u8 = 2;

/// Canonical Hang audio track name used by `@pipecat-ai/moq-transport`.
pub const AUDIO_TRACK_NAME: &str = "audio/data";

/// Canonical Hang streaming JSON transcript track name used by `@pipecat-ai/moq-transport`.
pub const TRANSCRIPT_TRACK_NAME: &str = "transcript.json.z";

const EVENT_CHANNEL_CAPACITY: usize = 1024;

/// Configuration decoded from UTF-8 JSON passed to `pipego_moq_session_new`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfig {
    /// MoQ relay URL (`https://`, `http://`, `moqt://`, `ws://`, `wss://`, `tcp://`, `tls://`),
    /// or empty / `loopback://` for in-process origin loopback testing.
    #[serde(default)]
    pub relay_url: String,
    /// Broadcast namespace prefix (default `"pipego"`).
    #[serde(default = "default_namespace")]
    pub namespace: String,
    /// Local publisher broadcast identifier (default `"bot"`).
    #[serde(default = "default_bot_id")]
    pub bot_id: String,
    /// Remote peer broadcast identifier to subscribe to (default `"client"`).
    #[serde(default = "default_client_id")]
    pub client_id: String,
    /// Audio sample rate in Hz advertised in `catalog.json` (default `48000`).
    #[serde(default = "default_sample_rate")]
    pub sample_rate: u32,
    /// Audio channel count advertised in `catalog.json` (default `1`).
    #[serde(default = "default_channels")]
    pub channels: u32,
}

fn default_namespace() -> String {
    "pipego".to_string()
}

fn default_bot_id() -> String {
    "bot".to_string()
}

fn default_client_id() -> String {
    "client".to_string()
}

fn default_sample_rate() -> u32 {
    48_000
}

fn default_channels() -> u32 {
    1
}

/// Deduplicates replayed records from a `Mode::Stream` transcript track using
/// per-publisher `epoch` and monotonically increasing `seq` numbers.
#[derive(Debug, Clone)]
pub struct TranscriptWatermark {
    epoch: Option<String>,
    last_seq: i64,
}

impl Default for TranscriptWatermark {
    fn default() -> Self {
        Self {
            epoch: None,
            last_seq: -1,
        }
    }
}

impl TranscriptWatermark {
    /// Returns `true` if `raw` should be delivered, or `false` if it is a
    /// duplicate replay of an already-seen `(epoch, seq)` record.
    pub fn accept(&mut self, raw: &[u8]) -> (bool, u64) {
        let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(raw)
        else {
            return (true, 0);
        };

        let incoming_epoch = map
            .get("epoch")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let incoming_seq = map.get("seq").and_then(|v| v.as_i64());

        if let Some(ep) = incoming_epoch
            && self.epoch.as_deref() != Some(ep.as_str())
        {
            self.epoch = Some(ep);
            self.last_seq = -1;
        }

        if let Some(seq) = incoming_seq {
            if seq <= self.last_seq {
                return (false, seq.max(0) as u64);
            }
            self.last_seq = seq;
            return (true, seq.max(0) as u64);
        }

        (true, 0)
    }
}

/// Stamps `seq` and `epoch` onto a JSON object payload when not already present.
pub fn stamp_transcript(raw: &[u8], seq: u64, epoch: &str) -> Vec<u8> {
    if let Ok(serde_json::Value::Object(mut map)) = serde_json::from_slice::<serde_json::Value>(raw)
    {
        map.entry("seq".to_string())
            .or_insert_with(|| serde_json::Value::from(seq));
        map.entry("epoch".to_string())
            .or_insert_with(|| serde_json::Value::from(epoch));
        if let Ok(encoded) = serde_json::to_vec(&serde_json::Value::Object(map)) {
            return encoded;
        }
    }
    raw.to_vec()
}

#[derive(Debug, Clone)]
struct InboundEvent {
    kind: u8,
    meta: u64,
    payload: Vec<u8>,
}

struct PublishState {
    audio_group: Option<group::Producer>,
    has_audio: bool,
    last_audio_ts_us: u64,
    group_count: u64,
    transcript_group: Option<group::Producer>,
    transcript_seq: u64,
    epoch: String,
}

/// Live MoQ-Lite / IETF MoQ + Hang session owning its Tokio runtime, published
/// Hang tracks, optional relay connection, and peer subscription tasks.
pub struct MoqSession {
    rt: Runtime,
    catalog_json: String,
    _pub_origin: origin::Producer,
    _sub_origin: origin::Producer,
    _route: origin::Route,
    _catalog_track: track::Producer,
    audio_track: track::Producer,
    transcript_track: track::Producer,
    pub_state: Mutex<PublishState>,
    events_rx: Mutex<mpsc::Receiver<InboundEvent>>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl MoqSession {
    /// Creates a new MoQ-Lite + Hang session according to `cfg`.
    pub fn new(cfg: SessionConfig) -> Result<Self, String> {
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

        let is_loopback = cfg.relay_url.is_empty() || cfg.relay_url.starts_with("loopback://");
        let parsed_url = if is_loopback {
            None
        } else {
            Some(
                Url::parse(&cfg.relay_url)
                    .map_err(|e| format!("invalid relayUrl {:?}: {e}", cfg.relay_url))?,
            )
        };

        let mut catalog = Catalog::<()>::default();
        catalog
            .audio
            .insert(
                AUDIO_TRACK_NAME,
                AudioConfig::new(AudioCodec::Opus, sample_rate, channels),
            )
            .map_err(|e| format!("insert catalog audio rendition: {e}"))?;
        catalog
            .json
            .insert(TRANSCRIPT_TRACK_NAME, JsonConfig::new(Mode::Stream))
            .map_err(|e| format!("insert catalog transcript track: {e}"))?;
        let catalog_json =
            serde_json::to_string(&catalog).map_err(|e| format!("serialize catalog json: {e}"))?;

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("pipego-moq")
            .build()
            .map_err(|e| format!("create tokio runtime: {e}"))?;

        let bot_path = join_broadcast_path(&cfg.namespace, &cfg.bot_id);
        let peer_path = join_broadcast_path(&cfg.namespace, &cfg.client_id);

        let (events_tx, events_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let (pub_origin, sub_origin, route, catalog_track, audio_track, transcript_track, tasks) =
            rt.block_on(async {
                let pub_origin = moq_tokio::origin::spawn();
                let route = pub_origin
                    .route(bot_path.as_str(), origin::RouteOptions::default())
                    .map_err(|e| format!("route broadcast {bot_path:?}: {e}"))?;

                let catalog_track = route
                    .broadcast()
                    .create_track(Catalog::DEFAULT_NAME, Catalog::default_track_info())
                    .ok_or_else(|| "create catalog track failed".to_string())?;
                let catalog_group = catalog_track
                    .append_group(frame::Frame::new(
                        Timestamp::ZERO,
                        Bytes::from(catalog_json.clone().into_bytes()),
                    ))
                    .map_err(|e| format!("append initial catalog group: {e}"))?;
                catalog_group
                    .finish()
                    .map_err(|e| format!("finish initial catalog group: {e}"))?;

                let audio_track = route
                    .broadcast()
                    .create_track(AUDIO_TRACK_NAME, hang_track_info(PRIORITY.audio))
                    .ok_or_else(|| "create audio track failed".to_string())?;

                let transcript_track = route
                    .broadcast()
                    .create_track(
                        TRANSCRIPT_TRACK_NAME,
                        track::Info::default().with_priority(PRIORITY.text),
                    )
                    .ok_or_else(|| "create transcript track failed".to_string())?;

                let mut tasks = Vec::new();
                let sub_origin = if let Some(url) = parsed_url {
                    let sub_origin = moq_tokio::origin::spawn();
                    let client = moq_tokio::client::Config::default()
                        .init()
                        .map_err(|e| format!("init moq-tokio client: {e}"))?
                        .with_publisher(pub_origin.consume())
                        .with_subscriber(sub_origin.clone());

                    let mut conn_shutdown = shutdown_rx.clone();
                    tasks.push(tokio::spawn(async move {
                        let connecting = client.connect(url);
                        tokio::select! {
                            res = connecting => {
                                if let Ok(conn) = res {
                                    let _ = conn_shutdown.changed().await;
                                    drop(conn);
                                }
                            }
                            _ = conn_shutdown.changed() => {}
                        }
                    }));
                    sub_origin
                } else {
                    pub_origin.clone()
                };

                let sub_consumer = sub_origin.consume();
                let sub_shutdown = shutdown_rx.clone();
                tasks.push(tokio::spawn(async move {
                    watch_peer_broadcast(sub_consumer, peer_path, events_tx, sub_shutdown).await;
                }));

                Ok::<_, String>((
                    pub_origin,
                    sub_origin,
                    route,
                    catalog_track,
                    audio_track,
                    transcript_track,
                    tasks,
                ))
            })?;

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let epoch = format!("pipego-{nanos}");

        Ok(Self {
            rt,
            catalog_json,
            _pub_origin: pub_origin,
            _sub_origin: sub_origin,
            _route: route,
            _catalog_track: catalog_track,
            audio_track,
            transcript_track,
            pub_state: Mutex::new(PublishState {
                audio_group: None,
                has_audio: false,
                last_audio_ts_us: 0,
                group_count: 1,
                transcript_group: None,
                transcript_seq: 0,
                epoch,
            }),
            events_rx: Mutex::new(events_rx),
            shutdown_tx,
            tasks: Mutex::new(tasks),
        })
    }

    /// Returns the rendered `hang::Catalog` JSON string published on `catalog.json`.
    pub fn catalog_json(&self) -> &str {
        &self.catalog_json
    }

    /// Publishes one encoded audio frame onto `audio/data` as a `hang::container::Frame`.
    pub fn publish_audio(&self, pts_us: u64, payload: &[u8]) -> Result<(), String> {
        let mut st = self
            .pub_state
            .lock()
            .map_err(|_| "publish state lock poisoned".to_string())?;

        let ts_us = if st.has_audio {
            pts_us.max(st.last_audio_ts_us.saturating_add(1))
        } else {
            pts_us
        };
        let timestamp =
            Timestamp::from_micros(ts_us).map_err(|e| format!("invalid audio timestamp: {e}"))?;
        let hang_frame = HangFrame {
            timestamp,
            payload: Bytes::copy_from_slice(payload),
        };

        if let Some(group) = st.audio_group.as_mut() {
            hang_frame
                .write_to(group)
                .map_err(|e| format!("write hang audio frame: {e}"))?;
        } else {
            let mut encoded = BytesMut::with_capacity(8 + payload.len());
            hang_frame
                .encode(&mut encoded)
                .map_err(|e| format!("encode hang audio frame: {e}"))?;
            let group = self
                .audio_track
                .append_group(frame::Frame::new(timestamp, encoded.freeze()))
                .map_err(|e| format!("append audio group: {e}"))?;
            st.audio_group = Some(group);
        }

        st.has_audio = true;
        st.last_audio_ts_us = ts_us;
        Ok(())
    }

    /// Closes the current audio group so the next `publish_audio` call opens a
    /// new MoQ group (for example at an utterance boundary or barge-in).
    pub fn next_group(&self) -> u64 {
        let Ok(mut st) = self.pub_state.lock() else {
            return 0;
        };
        if let Some(group) = st.audio_group.take() {
            let _ = group.finish();
        }
        st.group_count = st.group_count.saturating_add(1);
        st.group_count
    }

    /// Appends one UTF-8 JSON record onto `transcript.json.z` (`Mode::Stream`),
    /// stamping monotonic `seq` and `epoch` fields when absent.
    pub fn publish_transcript(&self, json_bytes: &[u8]) -> Result<(), String> {
        let mut st = self
            .pub_state
            .lock()
            .map_err(|_| "publish state lock poisoned".to_string())?;

        st.transcript_seq = st.transcript_seq.saturating_add(1);
        let stamped = stamp_transcript(json_bytes, st.transcript_seq, &st.epoch);
        let moq_frame = frame::Frame::new(Timestamp::unscaled(0), Bytes::from(stamped));

        if let Some(group) = st.transcript_group.as_mut() {
            group
                .write_frame(moq_frame)
                .map_err(|e| format!("write transcript frame: {e}"))?;
        } else {
            let group = self
                .transcript_track
                .append_group(moq_frame)
                .map_err(|e| format!("append transcript group: {e}"))?;
            st.transcript_group = Some(group);
        }
        Ok(())
    }

    /// Waits up to `timeout_ms` for the next inbound audio or transcript event.
    fn poll_event(&self, timeout_ms: u32) -> PollResult {
        let Ok(mut rx) = self.events_rx.lock() else {
            return PollResult::Closed;
        };
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        self.rt.block_on(async {
            if timeout_ms == 0 {
                return match rx.try_recv() {
                    Ok(ev) => PollResult::Event(ev),
                    Err(mpsc::error::TryRecvError::Empty) => PollResult::Timeout,
                    Err(mpsc::error::TryRecvError::Disconnected) => PollResult::Closed,
                };
            }
            match tokio::time::timeout(timeout, rx.recv()).await {
                Ok(Some(ev)) => PollResult::Event(ev),
                Ok(None) => PollResult::Closed,
                Err(_) => PollResult::Timeout,
            }
        })
    }
}

impl Drop for MoqSession {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Ok(mut st) = self.pub_state.lock() {
            if let Some(group) = st.audio_group.take() {
                let _ = group.finish();
            }
            if let Some(group) = st.transcript_group.take() {
                let _ = group.finish();
            }
        }
        if let Ok(mut tasks) = self.tasks.lock() {
            for handle in tasks.drain(..) {
                handle.abort();
            }
        }
    }
}

enum PollResult {
    Event(InboundEvent),
    Timeout,
    Closed,
}

fn join_broadcast_path(namespace: &str, id: &str) -> String {
    let ns = namespace.trim_matches('/');
    let id = id.trim_matches('/');
    match (ns.is_empty(), id.is_empty()) {
        (true, true) => "pipego/session".to_string(),
        (true, false) => id.to_string(),
        (false, true) => ns.to_string(),
        (false, false) => format!("{ns}/{id}"),
    }
}

async fn watch_peer_broadcast(
    consumer: origin::Consumer,
    peer_path: String,
    events_tx: mpsc::Sender<InboundEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let Ok(mut following) = consumer.follow(peer_path.as_str(), None) else {
        return;
    };

    let mut active_readers: Vec<JoinHandle<()>> = Vec::new();
    let watermark = std::sync::Arc::new(Mutex::new(TranscriptWatermark::default()));

    loop {
        let next = tokio::select! {
            res = following.available() => res,
            _ = shutdown_rx.changed() => break,
        };

        for handle in active_readers.drain(..) {
            handle.abort();
        }

        match next {
            Ok(Some(broadcast)) => {
                active_readers.push(tokio::spawn(read_audio_track(
                    broadcast.clone(),
                    events_tx.clone(),
                    shutdown_rx.clone(),
                )));
                active_readers.push(tokio::spawn(read_transcript_track(
                    broadcast,
                    events_tx.clone(),
                    watermark.clone(),
                    shutdown_rx.clone(),
                )));
            }
            Ok(None) => continue,
            Err(_) => break,
        }
    }

    for handle in active_readers.drain(..) {
        handle.abort();
    }
}

async fn read_audio_track(
    broadcast: broadcast::Consumer,
    events_tx: mpsc::Sender<InboundEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let Ok(track) = broadcast.track(AUDIO_TRACK_NAME) else {
        return;
    };
    let audio_sub =
        track::Subscription::default().with_ranges([track::Range::from(track::Start::Live {
            min: None,
            max: Some(Duration::from_millis(500)),
        })
        .with_priority(PRIORITY.audio)
        .with_order(track::Order::Ascending)]);
    let sub = tokio::select! {
        res = track.subscribe(audio_sub) => match res {
            Ok(sub) => sub,
            Err(_) => return,
        },
        _ = shutdown_rx.changed() => return,
    };
    let mut ordered = sub.ordered();

    loop {
        let group = tokio::select! {
            res = ordered.next_group() => match res {
                Ok(Some(group)) => group,
                _ => break,
            },
            _ = shutdown_rx.changed() => break,
        };
        let mut group = group;
        loop {
            let next_frame = tokio::select! {
                res = group.read_frame() => match res {
                    Ok(Some(f)) => f,
                    _ => break,
                },
                _ = shutdown_rx.changed() => return,
            };
            if let Ok(decoded) = HangFrame::decode(next_frame.payload) {
                let ev = InboundEvent {
                    kind: EVENT_AUDIO,
                    meta: decoded.timestamp.value(),
                    payload: decoded.payload.to_vec(),
                };
                if events_tx.send(ev).await.is_err() {
                    return;
                }
            }
        }
    }
}

async fn read_transcript_track(
    broadcast: broadcast::Consumer,
    events_tx: mpsc::Sender<InboundEvent>,
    watermark: std::sync::Arc<Mutex<TranscriptWatermark>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let Ok(track) = broadcast.track(TRANSCRIPT_TRACK_NAME) else {
        return;
    };
    let transcript_sub =
        track::Subscription::default().with_ranges([track::Range::from(track::Start::Live {
            min: None,
            max: None,
        })
        .with_priority(PRIORITY.text)
        .with_order(track::Order::Ascending)]);
    let sub = tokio::select! {
        res = track.subscribe(transcript_sub) => match res {
            Ok(sub) => sub,
            Err(_) => return,
        },
        _ = shutdown_rx.changed() => return,
    };
    let mut ordered = sub.ordered();

    loop {
        let group = tokio::select! {
            res = ordered.next_group() => match res {
                Ok(Some(group)) => group,
                _ => break,
            },
            _ = shutdown_rx.changed() => break,
        };
        let mut group = group;
        loop {
            let next_frame = tokio::select! {
                res = group.read_frame() => match res {
                    Ok(Some(f)) => f,
                    _ => break,
                },
                _ = shutdown_rx.changed() => return,
            };
            let raw = next_frame.payload.to_vec();
            let (accepted, seq) = watermark
                .lock()
                .map(|mut w| w.accept(&raw))
                .unwrap_or((true, 0));
            if !accepted {
                continue;
            }
            let ev = InboundEvent {
                kind: EVENT_TRANSCRIPT,
                meta: seq,
                payload: raw,
            };
            if events_tx.send(ev).await.is_err() {
                return;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// C-ABI FFI surface (loaded by Go via zero-CGO purego; all unsafe isolated here)
// ---------------------------------------------------------------------------

/// Returns the C-ABI version (`1`).
#[unsafe(no_mangle)]
pub extern "C" fn pipego_moq_abi_version() -> u32 {
    ABI_VERSION
}

/// Creates a new `MoqSession` from a UTF-8 JSON `SessionConfig`.
/// Returns null on invalid config or initialization failure.
///
/// # Safety
/// `cfg_ptr` must be valid for reads of `cfg_len` bytes when `cfg_len > 0`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_moq_session_new(
    cfg_ptr: *const u8,
    cfg_len: usize,
) -> *mut MoqSession {
    let result = std::panic::catch_unwind(|| {
        let bytes = if cfg_ptr.is_null() || cfg_len == 0 {
            &[][..]
        } else {
            // SAFETY: caller guarantees cfg_ptr is readable for cfg_len bytes.
            unsafe { std::slice::from_raw_parts(cfg_ptr, cfg_len) }
        };
        let cfg: SessionConfig = if bytes.is_empty() {
            serde_json::from_str("{}").ok()?
        } else {
            serde_json::from_slice(bytes).ok()?
        };
        let session = MoqSession::new(cfg).ok()?;
        Some(Box::into_raw(Box::new(session)))
    });
    match result {
        Ok(Some(ptr)) => ptr,
        _ => std::ptr::null_mut(),
    }
}

/// Destroys a `MoqSession` returned by `pipego_moq_session_new`.
///
/// # Safety
/// `handle` must be null or a live pointer previously returned by `pipego_moq_session_new`
/// and must not be freed more than once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_moq_session_free(handle: *mut MoqSession) {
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

/// Copies the session's `catalog.json` document into `buf_ptr`.
/// Returns bytes written on success, or `-1` if `handle` is null or `buf_cap` is too small.
///
/// # Safety
/// `handle` must be a valid session pointer; `buf_ptr` must be writable for `buf_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_moq_catalog_json(
    handle: *mut MoqSession,
    buf_ptr: *mut u8,
    buf_cap: usize,
) -> i32 {
    if handle.is_null() || buf_ptr.is_null() {
        return -1;
    }
    let result = std::panic::catch_unwind(|| {
        // SAFETY: handle is valid for the duration of this call.
        let session = unsafe { &*handle };
        let raw = session.catalog_json().as_bytes();
        if raw.len() > buf_cap || raw.len() > i32::MAX as usize {
            return -1;
        }
        // SAFETY: buf_ptr is valid for buf_cap >= raw.len() writable bytes.
        let out = unsafe { std::slice::from_raw_parts_mut(buf_ptr, raw.len()) };
        out.copy_from_slice(raw);
        raw.len() as i32
    });
    result.unwrap_or(-1)
}

/// Publishes one encoded audio frame onto `audio/data`. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` must be a valid session pointer; `data_ptr` must be readable for `data_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_moq_publish_audio(
    handle: *mut MoqSession,
    pts_us: u64,
    data_ptr: *const u8,
    data_len: usize,
) -> i32 {
    if handle.is_null() || (data_len > 0 && data_ptr.is_null()) {
        return -1;
    }
    let result = std::panic::catch_unwind(|| {
        // SAFETY: handle is valid for the duration of this call.
        let session = unsafe { &*handle };
        let data = if data_len == 0 {
            &[][..]
        } else {
            // SAFETY: caller guarantees data_ptr is readable for data_len bytes.
            unsafe { std::slice::from_raw_parts(data_ptr, data_len) }
        };
        match session.publish_audio(pts_us, data) {
            Ok(()) => 0,
            Err(_) => -1,
        }
    });
    result.unwrap_or(-1)
}

/// Finishes the current audio group so the next audio frame begins a new MoQ group.
/// Returns the new group count, or `0` on error.
///
/// # Safety
/// `handle` must be a valid session pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_moq_next_group(handle: *mut MoqSession) -> u64 {
    if handle.is_null() {
        return 0;
    }
    let result = std::panic::catch_unwind(|| {
        // SAFETY: handle is valid for the duration of this call.
        let session = unsafe { &*handle };
        session.next_group()
    });
    result.unwrap_or(0)
}

/// Appends one UTF-8 JSON record onto `transcript.json.z`. Returns `0` on success, `-1` on error.
///
/// # Safety
/// `handle` must be a valid session pointer; `json_ptr` must be readable for `json_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_moq_publish_transcript(
    handle: *mut MoqSession,
    json_ptr: *const u8,
    json_len: usize,
) -> i32 {
    if handle.is_null() || (json_len > 0 && json_ptr.is_null()) {
        return -1;
    }
    let result = std::panic::catch_unwind(|| {
        // SAFETY: handle is valid for the duration of this call.
        let session = unsafe { &*handle };
        let data = if json_len == 0 {
            &[][..]
        } else {
            // SAFETY: caller guarantees json_ptr is readable for json_len bytes.
            unsafe { std::slice::from_raw_parts(json_ptr, json_len) }
        };
        match session.publish_transcript(data) {
            Ok(()) => 0,
            Err(_) => -1,
        }
    });
    result.unwrap_or(-1)
}

/// Polls for the next inbound audio or transcript event up to `timeout_ms`.
///
/// Returns:
/// - `> 0`: number of payload bytes copied into `buf_ptr` (`*kind_out` and `*meta_out` populated)
/// - `0`: timeout elapsed with no event ready (or empty payload with `*kind_out != 0`)
/// - `-1`: session closed, invalid pointers, or payload exceeded `buf_cap`
///
/// # Safety
/// `handle` must be valid; `kind_out`, `meta_out`, and `buf_ptr` (for `buf_cap` bytes) must be writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pipego_moq_poll_event(
    handle: *mut MoqSession,
    kind_out: *mut u8,
    meta_out: *mut u64,
    buf_ptr: *mut u8,
    buf_cap: usize,
    timeout_ms: u32,
) -> i32 {
    if handle.is_null() || kind_out.is_null() || meta_out.is_null() || buf_ptr.is_null() {
        return -1;
    }
    let result = std::panic::catch_unwind(|| {
        // SAFETY: caller provides writable out pointers.
        unsafe {
            *kind_out = 0;
            *meta_out = 0;
        }
        // SAFETY: handle is valid for the duration of this call.
        let session = unsafe { &*handle };
        match session.poll_event(timeout_ms) {
            PollResult::Timeout => 0,
            PollResult::Closed => -1,
            PollResult::Event(ev) => {
                if ev.payload.len() > buf_cap || ev.payload.len() > i32::MAX as usize {
                    return -1;
                }
                // SAFETY: caller provides writable out pointers and buf_ptr of buf_cap >= payload.len().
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
    });
    result.unwrap_or(-1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transcript_watermark_dedups_and_resets_on_epoch_change() {
        let mut w = TranscriptWatermark::default();
        assert_eq!(
            w.accept(br#"{"type":"user-transcription","seq":1,"epoch":"e1"}"#),
            (true, 1)
        );
        assert_eq!(
            w.accept(br#"{"type":"user-transcription","seq":1,"epoch":"e1"}"#),
            (false, 1)
        );
        assert_eq!(
            w.accept(br#"{"type":"user-transcription","seq":0,"epoch":"e1"}"#),
            (false, 0)
        );
        assert_eq!(
            w.accept(br#"{"type":"user-transcription","seq":2,"epoch":"e1"}"#),
            (true, 2)
        );
        // New publisher epoch resets sequence floor.
        assert_eq!(
            w.accept(br#"{"type":"user-transcription","seq":1,"epoch":"e2"}"#),
            (true, 1)
        );
    }

    #[test]
    fn loopback_session_roundtrips_catalog_audio_and_transcript() {
        let cfg = SessionConfig {
            relay_url: "loopback://".to_string(),
            namespace: "test-ns".to_string(),
            bot_id: "peer".to_string(),
            client_id: "peer".to_string(),
            sample_rate: 48_000,
            channels: 1,
        };
        let session = MoqSession::new(cfg).expect("create loopback session");

        let cat: serde_json::Value =
            serde_json::from_str(session.catalog_json()).expect("valid catalog json");
        assert_eq!(cat["audio"]["renditions"]["audio/data"]["codec"], "opus");
        assert_eq!(
            cat["audio"]["renditions"]["audio/data"]["sampleRate"],
            48_000
        );
        assert_eq!(cat["json"]["tracks"]["transcript.json.z"]["mode"], "stream");

        session
            .publish_audio(1_000, b"\xfc\xff\xfe")
            .expect("publish first audio frame");
        session.next_group();
        session
            .publish_audio(21_000, b"\x01\x02\x03\x04")
            .expect("publish second audio frame in next group");

        session
            .publish_transcript(br#"{"label":"rtvi-ai","type":"bot-ready","data":{}}"#)
            .expect("publish transcript 1");
        // Explicitly send a duplicate seq in the same epoch — subscriber watermark must drop it.
        session
            .publish_transcript(br#"{"label":"rtvi-ai","type":"bot-ready","seq":1,"epoch":"e1"}"#)
            .expect("publish transcript 2");
        session
            .publish_transcript(br#"{"label":"rtvi-ai","type":"bot-ready","seq":1,"epoch":"e1"}"#)
            .expect("publish duplicate transcript");

        let mut got_audio = Vec::new();
        let mut got_transcripts = Vec::new();
        for _ in 0..10 {
            match session.poll_event(300) {
                PollResult::Event(ev) if ev.kind == EVENT_AUDIO => {
                    got_audio.push((ev.meta, ev.payload));
                }
                PollResult::Event(ev) if ev.kind == EVENT_TRANSCRIPT => {
                    got_transcripts.push(ev.payload);
                }
                _ => {
                    if got_audio.len() >= 2 && got_transcripts.len() >= 2 {
                        break;
                    }
                }
            }
        }

        assert_eq!(got_audio.len(), 2);
        assert_eq!(got_audio[0], (1_000, b"\xfc\xff\xfe".to_vec()));
        assert_eq!(got_audio[1], (21_000, b"\x01\x02\x03\x04".to_vec()));
        // Only 2 of the 3 transcript records should arrive (duplicate seq=1/epoch=e1 dropped).
        assert_eq!(got_transcripts.len(), 2);
    }
}
