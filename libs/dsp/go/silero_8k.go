package dsp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
)

const (
	sileroContext8k = 32
	sileroChunk8k   = 256
	sileroHidden    = 128
)

type conv1dLayer struct {
	weight  []float32
	bias    []float32
	outCh   int
	inCh    int
	kernel  int
	stride  int
	padding int
}

func (c *conv1dLayer) forward(input []float32, inLen int, relu bool) ([]float32, int) {
	outLen := (inLen+2*c.padding-c.kernel)/c.stride + 1
	out := make([]float32, c.outCh*outLen)
	for oc := range c.outCh {
		var b float32
		if len(c.bias) > oc {
			b = c.bias[oc]
		}
		for t := range outLen {
			acc := b
			baseIn := t*c.stride - c.padding
			for ic := range c.inCh {
				wOff := (oc*c.inCh + ic) * c.kernel
				xOff := ic * inLen
				for k := range c.kernel {
					idx := baseIn + k
					if idx >= 0 && idx < inLen {
						acc += c.weight[wOff+k] * input[xOff+idx]
					}
				}
			}
			if relu && acc < 0 {
				acc = 0
			}
			out[oc*outLen+t] = acc
		}
	}
	return out, outLen
}

// silero8kRunner executes the official 8kHz branch (If_0_else_branch) of silero_vad.onnx
// natively in pure Go without resampling to 16kHz.
type silero8kRunner struct {
	stft    conv1dLayer
	enc0    conv1dLayer
	enc1    conv1dLayer
	enc2    conv1dLayer
	enc3    conv1dLayer
	wIH     []float32
	wHH     []float32
	bIH     []float32
	bHH     []float32
	decW    []float32
	decB    float32
	h       [sileroHidden]float32
	c       [sileroHidden]float32
	context [sileroContext8k]float32
}

type silero8kWeights struct {
	stft conv1dLayer
	enc0 conv1dLayer
	enc1 conv1dLayer
	enc2 conv1dLayer
	enc3 conv1dLayer
	wIH  []float32
	wHH  []float32
	bIH  []float32
	bHH  []float32
	decW []float32
	decB float32
}

func parseSilero8kWeights(onnxBytes []byte) (*silero8kWeights, error) {
	graphBytes, err := extractONNXFieldBytes(onnxBytes, 7)
	if err != nil {
		return nil, err
	}
	consts := make(map[string]onnxFloatTensor)
	if err := collectSileroBranchConsts(graphBytes, "else_branch", consts); err != nil {
		return nil, err
	}
	find := func(suffix string) (onnxFloatTensor, error) {
		for k, v := range consts {
			if strings.HasSuffix(k, suffix) {
				return v, nil
			}
		}
		return onnxFloatTensor{}, fmt.Errorf("missing silero 8k tensor %s", suffix)
	}
	mkConv := func(wSuf, bSuf string, stride, pad int) (conv1dLayer, error) {
		wt, err := find(wSuf)
		if err != nil {
			return conv1dLayer{}, err
		}
		if len(wt.dims) != 3 {
			return conv1dLayer{}, fmt.Errorf("expected 3D conv weight for %s", wSuf)
		}
		var bias []float32
		if bSuf != "" {
			bt, err := find(bSuf)
			if err != nil {
				return conv1dLayer{}, err
			}
			bias = bt.data
		}
		return conv1dLayer{
			weight:  wt.data,
			bias:    bias,
			outCh:   wt.dims[0],
			inCh:    wt.dims[1],
			kernel:  wt.dims[2],
			stride:  stride,
			padding: pad,
		}, nil
	}

	stft, err := mkConv("stft.forward_basis_buffer", "", 64, 0)
	if err != nil {
		return nil, err
	}
	enc0, err := mkConv("encoder.0.reparam_conv.weight", "encoder.0.reparam_conv.bias", 1, 1)
	if err != nil {
		return nil, err
	}
	enc1, err := mkConv("encoder.1.reparam_conv.weight", "encoder.1.reparam_conv.bias", 2, 1)
	if err != nil {
		return nil, err
	}
	enc2, err := mkConv("encoder.2.reparam_conv.weight", "encoder.2.reparam_conv.bias", 2, 1)
	if err != nil {
		return nil, err
	}
	enc3, err := mkConv("encoder.3.reparam_conv.weight", "encoder.3.reparam_conv.bias", 1, 1)
	if err != nil {
		return nil, err
	}
	wIH, err := find("decoder.rnn.weight_ih")
	if err != nil {
		return nil, err
	}
	wHH, err := find("decoder.rnn.weight_hh")
	if err != nil {
		return nil, err
	}
	bIH, err := find("decoder.rnn.bias_ih")
	if err != nil {
		return nil, err
	}
	bHH, err := find("decoder.rnn.bias_hh")
	if err != nil {
		return nil, err
	}
	decW, err := find("decoder.decoder.2.weight")
	if err != nil {
		return nil, err
	}
	decB, err := find("decoder.decoder.2.bias")
	if err != nil {
		return nil, err
	}
	var db float32
	if len(decB.data) > 0 {
		db = decB.data[0]
	}
	return &silero8kWeights{
		stft: stft,
		enc0: enc0,
		enc1: enc1,
		enc2: enc2,
		enc3: enc3,
		wIH:  wIH.data,
		wHH:  wHH.data,
		bIH:  bIH.data,
		bHH:  bHH.data,
		decW: decW.data,
		decB: db,
	}, nil
}

func newSilero8kRunner(w *silero8kWeights) *silero8kRunner {
	return &silero8kRunner{
		stft: w.stft,
		enc0: w.enc0,
		enc1: w.enc1,
		enc2: w.enc2,
		enc3: w.enc3,
		wIH:  w.wIH,
		wHH:  w.wHH,
		bIH:  w.bIH,
		bHH:  w.bHH,
		decW: w.decW,
		decB: w.decB,
	}
}

func (r *silero8kRunner) reset() {
	clear(r.h[:])
	clear(r.c[:])
	clear(r.context[:])
}

func (r *silero8kRunner) processPCM16(pcm []byte) float32 {
	nSamples := len(pcm) / 2
	if nSamples == 0 {
		return 0
	}
	samples := make([]float32, nSamples)
	for i := range nSamples {
		samples[i] = float32(int16(binary.LittleEndian.Uint16(pcm[i*2:]))) / 32768.0
	}
	var maxProb float32
	for off := 0; off < len(samples); off += sileroChunk8k {
		end := min(off+sileroChunk8k, len(samples))
		p := r.forwardChunk(samples[off:end])
		if p > maxProb {
			maxProb = p
		}
	}
	return maxProb
}

func (r *silero8kRunner) forwardChunk(chunk []float32) float32 {
	var x [sileroContext8k + sileroChunk8k]float32 // 288
	copy(x[:sileroContext8k], r.context[:])
	n := min(len(chunk), sileroChunk8k)
	copy(x[sileroContext8k:sileroContext8k+n], chunk[:n])
	copy(r.context[:], x[len(x)-sileroContext8k:])

	// Right reflection-pad by 32 samples -> 320 samples
	var padded [320]float32
	copy(padded[:288], x[:])
	for i := range 32 {
		padded[288+i] = x[286-i]
	}

	stftOut, frames := r.stft.forward(padded[:], len(padded), false)
	bins := r.stft.outCh / 2
	mag := make([]float32, bins*frames)
	for b := range bins {
		for t := range frames {
			re := stftOut[b*frames+t]
			im := stftOut[(b+bins)*frames+t]
			mag[b*frames+t] = float32(math.Sqrt(float64(re*re + im*im)))
		}
	}

	y, l := r.enc0.forward(mag, frames, true)
	y, l = r.enc1.forward(y, l, true)
	y, l = r.enc2.forward(y, l, true)
	y, _ = r.enc3.forward(y, l, true)

	var gates [4 * sileroHidden]float32
	for row := range 4 * sileroHidden {
		sum := r.bIH[row] + r.bHH[row]
		rowOff := row * sileroHidden
		for k := range sileroHidden {
			sum += r.wIH[rowOff+k]*y[k] + r.wHH[rowOff+k]*r.h[k]
		}
		gates[row] = sum
	}

	for k := range sileroHidden {
		ig := fastSigmoid(gates[k])
		fg := fastSigmoid(gates[sileroHidden+k])
		gg := float32(math.Tanh(float64(gates[2*sileroHidden+k])))
		og := fastSigmoid(gates[3*sileroHidden+k])
		r.c[k] = fg*r.c[k] + ig*gg
		r.h[k] = og * float32(math.Tanh(float64(r.c[k])))
	}

	logit := r.decB
	for k := range sileroHidden {
		act := r.h[k]
		if act < 0 {
			act = 0
		}
		logit += r.decW[k] * act
	}
	return fastSigmoid(logit)
}

func fastSigmoid(x float32) float32 {
	return float32(1.0 / (1.0 + math.Exp(float64(-x))))
}

// Minimal pure-Go protobuf wire decoder for extracting ONNX float Constant tensors.
type onnxFloatTensor struct {
	dims []int
	data []float32
}

func readVarint(buf []byte, pos int) (uint64, int, error) {
	var val uint64
	var shift uint
	for pos < len(buf) {
		b := buf[pos]
		pos++
		val |= uint64(b&0x7F) << shift
		if b&0x80 == 0 {
			return val, pos, nil
		}
		shift += 7
		if shift >= 64 {
			return 0, pos, errors.New("varint overflow")
		}
	}
	return 0, pos, errors.New("unexpected EOF in varint")
}

func extractONNXFieldBytes(buf []byte, targetField uint64) ([]byte, error) {
	pos := 0
	for pos < len(buf) {
		tag, next, err := readVarint(buf, pos)
		if err != nil {
			return nil, err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, pos, err = readVarint(buf, pos)
			if err != nil {
				return nil, err
			}
		case 1:
			pos += 8
		case 2:
			ln, npos, err := readVarint(buf, pos)
			if err != nil {
				return nil, err
			}
			end := npos + int(ln)
			if end > len(buf) {
				return nil, errors.New("field length out of bounds")
			}
			if fn == targetField {
				return buf[npos:end], nil
			}
			pos = end
		case 5:
			pos += 4
		default:
			return nil, fmt.Errorf("unsupported wire type %d", wt)
		}
	}
	return nil, fmt.Errorf("field %d not found", targetField)
}

func collectSileroBranchConsts(graphBuf []byte, branchAttrName string, out map[string]onnxFloatTensor) error {
	pos := 0
	for pos < len(graphBuf) {
		tag, next, err := readVarint(graphBuf, pos)
		if err != nil {
			return err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, pos, err = readVarint(graphBuf, pos)
			if err != nil {
				return err
			}
		case 1:
			pos += 8
		case 2:
			ln, npos, err := readVarint(graphBuf, pos)
			if err != nil {
				return err
			}
			end := npos + int(ln)
			if end > len(graphBuf) {
				return errors.New("graph field out of bounds")
			}
			if fn == 1 { // NodeProto
				if err := parseSileroNode(graphBuf[npos:end], branchAttrName, out); err != nil {
					return err
				}
			}
			pos = end
		case 5:
			pos += 4
		default:
			return fmt.Errorf("unsupported wire type %d", wt)
		}
	}
	return nil
}

func parseSileroNode(nodeBuf []byte, branchAttrName string, out map[string]onnxFloatTensor) error {
	var outputs []string
	var nodeName, opType string
	var attrs [][]byte

	pos := 0
	for pos < len(nodeBuf) {
		tag, next, err := readVarint(nodeBuf, pos)
		if err != nil {
			return err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, pos, err = readVarint(nodeBuf, pos)
			if err != nil {
				return err
			}
		case 1:
			pos += 8
		case 2:
			ln, npos, err := readVarint(nodeBuf, pos)
			if err != nil {
				return err
			}
			end := npos + int(ln)
			val := nodeBuf[npos:end]
			switch fn {
			case 2:
				outputs = append(outputs, string(val))
			case 3:
				nodeName = string(val)
			case 4:
				opType = string(val)
			case 5:
				attrs = append(attrs, val)
			}
			pos = end
		case 5:
			pos += 4
		}
	}

	if opType == "Constant" && len(outputs) > 0 && branchAttrName == "" {
		for _, ab := range attrs {
			aname, tensorBytes, _ := parseSileroAttr(ab)
			if aname == "value" && len(tensorBytes) > 0 {
				if ft, err := decodeFloatTensor(tensorBytes); err == nil && len(ft.data) > 0 {
					out[outputs[0]] = ft
				}
			}
		}
	}
	if opType == "If" && nodeName == "If_0" && branchAttrName != "" {
		for _, ab := range attrs {
			aname, _, subGraph := parseSileroAttr(ab)
			if aname == branchAttrName && len(subGraph) > 0 {
				if err := collectSileroBranchConsts(subGraph, "", out); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func parseSileroAttr(attrBuf []byte) (name string, tensorBytes []byte, graphBytes []byte) {
	pos := 0
	for pos < len(attrBuf) {
		tag, next, err := readVarint(attrBuf, pos)
		if err != nil {
			return
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, pos, _ = readVarint(attrBuf, pos)
		case 1:
			pos += 8
		case 2:
			ln, npos, err := readVarint(attrBuf, pos)
			if err != nil {
				return
			}
			end := npos + int(ln)
			val := attrBuf[npos:end]
			switch fn {
			case 1:
				name = string(val)
			case 5:
				tensorBytes = val
			case 6:
				graphBytes = val
			}
			pos = end
		case 5:
			pos += 4
		}
	}
	return
}

func decodeFloatTensor(tBuf []byte) (onnxFloatTensor, error) {
	var dims []int
	var floatData []float32
	var rawData []byte
	dataType := 1 // default FLOAT

	pos := 0
	for pos < len(tBuf) {
		tag, next, err := readVarint(tBuf, pos)
		if err != nil {
			return onnxFloatTensor{}, err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			v, npos, err := readVarint(tBuf, pos)
			if err != nil {
				return onnxFloatTensor{}, err
			}
			pos = npos
			switch fn {
			case 1:
				dims = append(dims, int(v))
			case 2:
				dataType = int(v)
			}
		case 1:
			pos += 8
		case 2:
			ln, npos, err := readVarint(tBuf, pos)
			if err != nil {
				return onnxFloatTensor{}, err
			}
			end := npos + int(ln)
			val := tBuf[npos:end]
			switch fn {
			case 1: // packed dims
				p := 0
				for p < len(val) {
					dv, np, err := readVarint(val, p)
					if err != nil {
						break
					}
					dims = append(dims, int(dv))
					p = np
				}
			case 4: // packed float_data
				for i := 0; i+4 <= len(val); i += 4 {
					floatData = append(floatData, math.Float32frombits(binary.LittleEndian.Uint32(val[i:])))
				}
			case 9: // raw_data
				rawData = val
			}
			pos = end
		case 5:
			if fn == 4 && pos+4 <= len(tBuf) {
				floatData = append(floatData, math.Float32frombits(binary.LittleEndian.Uint32(tBuf[pos:])))
			}
			pos += 4
		}
	}
	if dataType != 1 {
		return onnxFloatTensor{}, errors.New("not a float32 tensor")
	}
	if len(floatData) > 0 {
		return onnxFloatTensor{dims: dims, data: floatData}, nil
	}
	if len(rawData) > 0 && len(rawData)%4 == 0 {
		data := make([]float32, len(rawData)/4)
		for i := range data {
			data[i] = math.Float32frombits(binary.LittleEndian.Uint32(rawData[i*4:]))
		}
		return onnxFloatTensor{dims: dims, data: data}, nil
	}
	return onnxFloatTensor{}, errors.New("empty float32 tensor")
}
