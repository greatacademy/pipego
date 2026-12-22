import assert from "node:assert/strict";
import test from "node:test";

import {
  MoQStreamDecoder,
  PipeGoMoQTransport,
  TrackKind,
  acceptTranscriptRecord,
  createTranscriptWatermark,
  encodeMoQObject,
} from "../src/index.ts";

test("encodeMoQObject and MoQStreamDecoder round-trip across split chunks", () => {
  const payload = new Uint8Array([1, 2, 3, 4, 5, 6]);
  const wire = encodeMoQObject(
    {
      namespace: "pipego/room-1",
      trackName: "audio0",
      kind: TrackKind.Audio,
      groupID: 7n,
      objectID: 42n,
      meta: 16000,
    },
    payload,
  );

  // Verify exact 27-byte fixed header + namespace + trackName + payload length.
  assert.equal(wire.byteLength, 27 + "pipego/room-1".length + "audio0".length + payload.length);

  // Feed byte-by-byte to stress chunk reassembly across boundaries.
  const decoder = new MoQStreamDecoder();
  const decoded = [];
  for (let i = 0; i < wire.byteLength; i++) {
    decoded.push(...decoder.push(wire.subarray(i, i + 1)));
  }

  assert.equal(decoded.length, 1);
  assert.equal(decoded[0].header.namespace, "pipego/room-1");
  assert.equal(decoded[0].header.trackName, "audio0");
  assert.equal(decoded[0].header.kind, TrackKind.Audio);
  assert.equal(decoded[0].header.groupID, 7n);
  assert.equal(decoded[0].header.objectID, 42n);
  assert.equal(decoded[0].header.meta, 16000);
  assert.deepEqual(decoded[0].payload, payload);
});

test("PipeGoMoQTransport exchanges RTVI control and audio frames over bidirectional streams", async () => {
  // In-memory loopback pipe simulating a WebTransport bidirectional stream.
  const loopback = new TransformStream<Uint8Array, Uint8Array>();

  const transport = new PipeGoMoQTransport({
    namespace: "pipego/test",
    sampleRate: 16000,
    connectStream: async () => ({
      readable: loopback.readable,
      writable: loopback.writable,
    }),
  });

  const gotMessages: unknown[] = [];
  const gotAudio: Array<{ len: number; sr: number }> = [];

  const doneMsg = new Promise<void>((resolve) => {
    transport.onMessage((msg) => {
      gotMessages.push(msg);
      resolve();
    });
  });
  const doneAudio = new Promise<void>((resolve) => {
    transport.onAudio((pcm, sr) => {
      gotAudio.push({ len: pcm.byteLength, sr });
      resolve();
    });
  });

  await transport.connect();
  assert.equal(transport.state, "connected");

  await transport.sendReadyMessage();
  await transport.sendAudio(new Uint8Array(640), 16000);

  await Promise.all([doneMsg, doneAudio]);

  assert.equal(gotMessages.length, 1);
  assert.equal((gotMessages[0] as { type: string }).type, "client-ready");
  assert.deepEqual(gotAudio, [{ len: 640, sr: 16000 }]);

  await transport.disconnect();
  assert.equal(transport.state, "disconnected");
});

test("acceptTranscriptRecord deduplicates replayed seqs and resets on epoch change", () => {
  const wm = createTranscriptWatermark();
  assert.equal(acceptTranscriptRecord(wm, { seq: 1, epoch: "e1" }), true);
  assert.equal(acceptTranscriptRecord(wm, { seq: 1, epoch: "e1" }), false);
  assert.equal(acceptTranscriptRecord(wm, { seq: 0, epoch: "e1" }), false);
  assert.equal(acceptTranscriptRecord(wm, { seq: 2, epoch: "e1" }), true);
  // New publisher epoch resets sequence floor.
  assert.equal(acceptTranscriptRecord(wm, { seq: 1, epoch: "e2" }), true);
  // Messages without seq pass through unconditionally.
  assert.equal(acceptTranscriptRecord(wm, {}), true);
});
