/**
 * @pipego/moq-transport
 *
 * Thin, zero-dependency Media over QUIC (MoQ / WebTransport) transport plugin
 * byte-compatible with PipeGo's `libs/transports/moq` wire protocol and usable
 * standalone or as a custom transport adapter for `@pipecat-ai/client-js`.
 */

export const TrackKind = {
  Audio: 1,
  Video: 2,
  Control: 3,
} as const;

export type TrackKindValue = (typeof TrackKind)[keyof typeof TrackKind];

export interface MoQObjectHeader {
  namespace: string;
  trackName: string;
  kind: TrackKindValue;
  groupID: bigint;
  objectID: bigint;
  /** Sample rate (Hz) for Audio; packed `(width << 16) | height` for Video. */
  meta: number;
}

export interface MoQObject {
  header: MoQObjectHeader;
  payload: Uint8Array;
}

export interface RTVIMessage {
  label: string;
  type: string;
  id?: string;
  data?: unknown;
  /** Optional monotonic sequence number used on MoQ append-log transcript tracks. */
  seq?: number;
  /** Optional publisher session epoch used to reset sequence watermarks on restart. */
  epoch?: string;
}

/**
 * Watermark tracking the highest delivered `(epoch, seq)` pair on a MoQ
 * transcript append-log track (`transcript.json.z`) so replayed records on
 * reconnect are ignored without dropping a restarted publisher's stream.
 */
export interface TranscriptWatermark {
  epoch: string | null;
  lastSeq: number;
}

/**
 * Creates a fresh empty `TranscriptWatermark`.
 */
export function createTranscriptWatermark(): TranscriptWatermark {
  return { epoch: null, lastSeq: -1 };
}

/**
 * Returns `true` when `record` should be delivered and advances `watermark`.
 * Returns `false` when `record.seq` is less than or equal to `watermark.lastSeq`
 * within the same `epoch`. A new `epoch` resets `lastSeq` to `-1`.
 */
export function acceptTranscriptRecord(
  watermark: TranscriptWatermark,
  record: Pick<RTVIMessage, "seq" | "epoch">,
): boolean {
  if (typeof record.epoch === "string" && record.epoch.length > 0) {
    if (watermark.epoch !== record.epoch) {
      watermark.epoch = record.epoch;
      watermark.lastSeq = -1;
    }
  }
  if (typeof record.seq === "number" && Number.isFinite(record.seq)) {
    if (record.seq <= watermark.lastSeq) {
      return false;
    }
    watermark.lastSeq = record.seq;
  }
  return true;
}

export interface MoQStreamPair {
  readable: ReadableStream<Uint8Array>;
  writable: WritableStream<Uint8Array>;
  close?: () => Promise<void> | void;
}

export interface PipeGoMoQTransportOptions {
  /** WebTransport endpoint URL (e.g. `https://localhost:4433/moq`). */
  url?: string;
  /** MoQ track namespace (default `"pipego/session"`). */
  namespace?: string;
  /** Audio track name (default `"audio0"`). */
  audioTrack?: string;
  /** Control/RTVI track name (default `"control0"`). */
  controlTrack?: string;
  /** PCM16 mono sample rate in Hz (default `16000`). */
  sampleRate?: number;
  /**
   * Optional custom stream connector (e.g. WebTransport polyfill or in-memory
   * pipe for unit tests). Defaults to browser `globalThis.WebTransport`.
   */
  connectStream?: () => Promise<MoQStreamPair>;
}

const FIXED_HEADER_BYTES = 27;
const MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

/**
 * Encodes a MoQ object header and payload into PipeGo's 27-byte big-endian
 * length-prefixed wire format (matching `libs/transports/moq.EncodeObject`).
 */
export function encodeMoQObject(header: MoQObjectHeader, payload: Uint8Array): Uint8Array {
  const nsBytes = textEncoder.encode(header.namespace);
  const tnBytes = textEncoder.encode(header.trackName);
  if (nsBytes.byteLength > 255 || tnBytes.byteLength > 255) {
    throw new RangeError("moq namespace or trackName exceeds 255 bytes");
  }
  if (payload.byteLength > MAX_PAYLOAD_BYTES) {
    throw new RangeError(`moq payload ${payload.byteLength} exceeds 16MiB limit`);
  }

  const total = FIXED_HEADER_BYTES + nsBytes.byteLength + tnBytes.byteLength + payload.byteLength;
  const out = new Uint8Array(total);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);

  out[0] = nsBytes.byteLength;
  out[1] = tnBytes.byteLength;
  out[2] = header.kind;
  view.setBigUint64(3, header.groupID, false);
  view.setBigUint64(11, header.objectID, false);
  view.setUint32(19, header.meta >>> 0, false);
  view.setUint32(23, payload.byteLength >>> 0, false);

  let offset = FIXED_HEADER_BYTES;
  out.set(nsBytes, offset);
  offset += nsBytes.byteLength;
  out.set(tnBytes, offset);
  offset += tnBytes.byteLength;
  out.set(payload, offset);

  return out;
}

/**
 * Streaming decoder that reassembles PipeGo MoQ binary objects across arbitrary
 * QUIC / WebTransport chunk boundaries.
 */
export class MoQStreamDecoder {
  #buf: Uint8Array = new Uint8Array(0);

  push(chunk: Uint8Array): MoQObject[] {
    if (chunk.byteLength === 0) {
      return [];
    }
    const merged = new Uint8Array(this.#buf.byteLength + chunk.byteLength);
    merged.set(this.#buf, 0);
    merged.set(chunk, this.#buf.byteLength);
    this.#buf = merged;

    const objects: MoQObject[] = [];
    let offset = 0;

    while (this.#buf.byteLength - offset >= FIXED_HEADER_BYTES) {
      const view = new DataView(this.#buf.buffer, this.#buf.byteOffset + offset, FIXED_HEADER_BYTES);
      const nsLen = this.#buf[offset];
      const tnLen = this.#buf[offset + 1];
      const kind = this.#buf[offset + 2] as TrackKindValue;
      const groupID = view.getBigUint64(3, false);
      const objectID = view.getBigUint64(11, false);
      const meta = view.getUint32(19, false);
      const payloadLen = view.getUint32(23, false);

      if (payloadLen > MAX_PAYLOAD_BYTES) {
        throw new RangeError(`moq object payload ${payloadLen} exceeds 16MiB limit`);
      }

      const frameLen = FIXED_HEADER_BYTES + nsLen + tnLen + payloadLen;
      if (this.#buf.byteLength - offset < frameLen) {
        break;
      }

      const nsStart = offset + FIXED_HEADER_BYTES;
      const tnStart = nsStart + nsLen;
      const payloadStart = tnStart + tnLen;

      const namespace = textDecoder.decode(this.#buf.subarray(nsStart, tnStart));
      const trackName = textDecoder.decode(this.#buf.subarray(tnStart, payloadStart));
      const payload = this.#buf.slice(payloadStart, payloadStart + payloadLen);

      objects.push({
        header: { namespace, trackName, kind, groupID, objectID, meta },
        payload,
      });
      offset += frameLen;
    }

    if (offset > 0) {
      this.#buf = this.#buf.slice(offset);
    }
    return objects;
  }
}

export type TransportState = "disconnected" | "connecting" | "connected" | "error";

/**
 * Thin Pipecat-compatible MoQ/WebTransport client adapter targeting PipeGo's
 * `libs/transports/moq` server transport.
 */
export class PipeGoMoQTransport {
  readonly #opts: Required<Omit<PipeGoMoQTransportOptions, "connectStream">> & {
    connectStream?: () => Promise<MoQStreamPair>;
  };

  #state: TransportState = "disconnected";
  #stream: MoQStreamPair | null = null;
  #writer: WritableStreamDefaultWriter<Uint8Array> | null = null;
  #reader: ReadableStreamDefaultReader<Uint8Array> | null = null;
  #groupID = 1n;
  #objectID = 0n;
  #msgHandlers = new Set<(msg: RTVIMessage) => void>();
  #audioHandlers = new Set<(pcm: Uint8Array, sampleRate: number) => void>();
  #watermark: TranscriptWatermark = createTranscriptWatermark();

  constructor(options: PipeGoMoQTransportOptions = {}) {
    this.#opts = {
      url: options.url ?? "",
      namespace: options.namespace ?? "pipego/session",
      audioTrack: options.audioTrack ?? "audio0",
      controlTrack: options.controlTrack ?? "control0",
      sampleRate: options.sampleRate ?? 16000,
      connectStream: options.connectStream,
    };
  }

  get state(): TransportState {
    return this.#state;
  }

  onMessage(handler: (msg: RTVIMessage) => void): () => void {
    this.#msgHandlers.add(handler);
    return () => this.#msgHandlers.delete(handler);
  }

  onAudio(handler: (pcm: Uint8Array, sampleRate: number) => void): () => void {
    this.#audioHandlers.add(handler);
    return () => this.#audioHandlers.delete(handler);
  }

  nextGroup(): bigint {
    this.#objectID = 0n;
    this.#groupID += 1n;
    return this.#groupID;
  }

  async connect(): Promise<void> {
    this.#state = "connecting";
    try {
      if (this.#opts.connectStream) {
        this.#stream = await this.#opts.connectStream();
      } else {
        this.#stream = await this.#connectWebTransport(this.#opts.url);
      }
      this.#writer = this.#stream.writable.getWriter();
      this.#reader = this.#stream.readable.getReader();
      this.#state = "connected";
      void this.#readLoop();
    } catch (err) {
      this.#state = "error";
      throw err;
    }
  }

  async sendReadyMessage(): Promise<void> {
    await this.sendMessage({
      label: "rtvi-ai",
      type: "client-ready",
      data: { version: "1.1.0", about: { library: "@pipego/moq-transport" } },
    });
  }

  async sendMessage(message: RTVIMessage): Promise<void> {
    if (!this.#writer) {
      throw new Error("PipeGoMoQTransport is not connected");
    }
    const payload = textEncoder.encode(JSON.stringify(message));
    const frame = encodeMoQObject(
      {
        namespace: this.#opts.namespace,
        trackName: this.#opts.controlTrack,
        kind: TrackKind.Control,
        groupID: this.#groupID,
        objectID: ++this.#objectID,
        meta: 0,
      },
      payload,
    );
    await this.#writer.write(frame);
  }

  async sendAudio(pcm: Uint8Array, sampleRate = this.#opts.sampleRate): Promise<void> {
    if (!this.#writer) {
      throw new Error("PipeGoMoQTransport is not connected");
    }
    const frame = encodeMoQObject(
      {
        namespace: this.#opts.namespace,
        trackName: this.#opts.audioTrack,
        kind: TrackKind.Audio,
        groupID: this.#groupID,
        objectID: ++this.#objectID,
        meta: sampleRate,
      },
      pcm,
    );
    await this.#writer.write(frame);
  }

  async disconnect(): Promise<void> {
    this.#state = "disconnected";
    try {
      await this.#reader?.cancel();
    } catch {
      // ignore cancel errors during teardown
    }
    try {
      await this.#writer?.close();
    } catch {
      // ignore close errors during teardown
    }
    await this.#stream?.close?.();
    this.#reader = null;
    this.#writer = null;
    this.#stream = null;
  }

  async #readLoop(): Promise<void> {
    const decoder = new MoQStreamDecoder();
    try {
      while (this.#reader) {
        const { value, done } = await this.#reader.read();
        if (done) {
          break;
        }
        for (const obj of decoder.push(value)) {
          if (obj.header.kind === TrackKind.Control) {
            try {
              const msg = JSON.parse(textDecoder.decode(obj.payload)) as RTVIMessage;
              if (!acceptTranscriptRecord(this.#watermark, msg)) {
                continue;
              }
              for (const fn of this.#msgHandlers) {
                fn(msg);
              }
            } catch {
              // ignore malformed control JSON
            }
          } else if (obj.header.kind === TrackKind.Audio) {
            const sr = obj.header.meta || this.#opts.sampleRate;
            for (const fn of this.#audioHandlers) {
              fn(obj.payload, sr);
            }
          }
        }
      }
    } catch {
      if (this.#state === "connected") {
        this.#state = "error";
      }
    }
  }

  async #connectWebTransport(url: string): Promise<MoQStreamPair> {
    if (!url) {
      throw new Error("PipeGoMoQTransport requires a WebTransport url or custom connectStream");
    }
    const WebTransportCtor = (globalThis as unknown as {
      WebTransport?: new (url: string) => {
        ready: Promise<void>;
        close: () => void;
        createBidirectionalStream: () => Promise<{
          readable: ReadableStream<Uint8Array>;
          writable: WritableStream<Uint8Array>;
        }>;
      };
    }).WebTransport;
    if (!WebTransportCtor) {
      throw new Error("WebTransport is not available in this runtime");
    }
    const wt = new WebTransportCtor(url);
    await wt.ready;
    const bidi = await wt.createBidirectionalStream();
    return {
      readable: bidi.readable,
      writable: bidi.writable,
      close: () => wt.close(),
    };
  }
}
