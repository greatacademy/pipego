package moq

import "encoding/json"

// TranscriptWatermark tracks the highest delivered (epoch, seq) pair on an
// append-log MoQ transcript track (transcript.json.z) so replayed records
// after reconnects are dropped without losing new publisher epochs.
type TranscriptWatermark struct {
	Epoch   string
	LastSeq int64
	HasSeq  bool
}

// AcceptTranscriptRecord checks whether raw JSON bytes represent a new record
// beyond w's watermark. When the record carries a new non-empty "epoch", the
// sequence floor resets; when it carries a numeric "seq" <= w.LastSeq within
// the same epoch, AcceptTranscriptRecord returns false. Records without a
// numeric "seq" field are always accepted.
func AcceptTranscriptRecord(w *TranscriptWatermark, raw []byte) bool {
	if w == nil {
		return true
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return true
	}

	if ep, ok := obj["epoch"].(string); ok && ep != "" {
		if w.Epoch != ep {
			w.Epoch = ep
			w.LastSeq = -1
			w.HasSeq = false
		}
	}

	if seqVal, ok := obj["seq"].(float64); ok {
		seq := int64(seqVal)
		if w.HasSeq && seq <= w.LastSeq {
			return false
		}
		w.LastSeq = seq
		w.HasSeq = true
	}
	return true
}

// StampTranscriptRecord injects "seq" and "epoch" fields into a JSON object
// payload when not already present, matching the transcript append-log format
// expected by MoQ-Lite / Hang transcript subscribers.
func StampTranscriptRecord(raw []byte, seq uint64, epoch string) []byte {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return raw
	}
	if _, exists := obj["seq"]; !exists {
		obj["seq"] = seq
	}
	if epoch != "" {
		if _, exists := obj["epoch"]; !exists {
			obj["epoch"] = epoch
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return raw
	}
	return out
}
