package smartturn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
)

const (
	stSampleRate   = 16000
	stNFFT         = 400
	stHopLength    = 160
	stNMels        = 80
	stMaxSecs      = 8
	stMaxSamples   = stSampleRate * stMaxSecs   // 128,000
	stTargetFrames = stMaxSamples / stHopLength // 800
	stNFreqs       = stNFFT/2 + 1               // 201
)

var (
	melInitOnce   sync.Once
	melFilterbank []float64
	windowedCos   [stNFreqs][stNFFT]float64
	windowedSin   [stNFreqs][stNFFT]float64
)

func initWhisperFeatures() {
	melInitOnce.Do(func() {
		var win [stNFFT]float64
		for i := range stNFFT {
			win[i] = 0.5 * (1.0 - math.Cos(2.0*math.Pi*float64(i)/float64(stNFFT)))
		}
		for k := range stNFreqs {
			ang := -2.0 * math.Pi * float64(k) / float64(stNFFT)
			for n := range stNFFT {
				windowedCos[k][n] = win[n] * math.Cos(ang*float64(n))
				windowedSin[k][n] = win[n] * math.Sin(ang*float64(n))
			}
		}
		melFilterbank = buildSlaneyMelFilters(float64(stSampleRate), stNFFT, stNMels)
	})
}

func hzToMelSlaney(hz float64) float64 {
	const minLogHz = 1000.0
	const minLogMel = 15.0
	logstep := 27.0 / math.Log(6.4)
	if hz >= minLogHz {
		return minLogMel + math.Log(hz/minLogHz)*logstep
	}
	return 3.0 * hz / 200.0
}

func melToHzSlaney(mel float64) float64 {
	const minLogHz = 1000.0
	const minLogMel = 15.0
	logstep := math.Log(6.4) / 27.0
	if mel >= minLogMel {
		return minLogHz * math.Exp(logstep*(mel-minLogMel))
	}
	return 200.0 * mel / 3.0
}

func buildSlaneyMelFilters(sr float64, nFFT, nMels int) []float64 {
	nFreqs := nFFT/2 + 1
	fMax := sr / 2.0
	melMin := hzToMelSlaney(0)
	melMax := hzToMelSlaney(fMax)

	melPts := make([]float64, nMels+2)
	hzPts := make([]float64, nMels+2)
	for i := range nMels + 2 {
		melPts[i] = melMin + (melMax-melMin)*float64(i)/float64(nMels+1)
		hzPts[i] = melToHzSlaney(melPts[i])
	}
	fftFreqs := make([]float64, nFreqs)
	for k := range nFreqs {
		fftFreqs[k] = fMax * float64(k) / float64(nFreqs-1)
	}
	weights := make([]float64, nMels*nFreqs)
	for m := range nMels {
		fL, fC, fR := hzPts[m], hzPts[m+1], hzPts[m+2]
		enorm := 2.0 / max(1e-12, fR-fL)
		for k, f := range fftFreqs {
			lower := (f - fL) / max(1e-12, fC-fL)
			upper := (fR - f) / max(1e-12, fR-fC)
			w := max(0.0, min(lower, upper)) * enorm
			weights[m*nFreqs+k] = w
		}
	}
	return weights
}

// ComputeWhisperLogMel extracts Whisper-compatible [80, 800] Slaney Log-Mel features
// from 16kHz float32 audio samples, matching Pipecat's _whisper_features.py and smartturn/rust/src/lib.rs.
func ComputeWhisperLogMel(samples []float32) []float32 {
	initWhisperFeatures()

	x := make([]float32, stMaxSamples)
	if len(samples) >= stMaxSamples {
		copy(x, samples[len(samples)-stMaxSamples:])
	} else {
		copy(x[stMaxSamples-len(samples):], samples)
	}

	n := float64(len(x))
	var sum float64
	for _, v := range x {
		sum += float64(v)
	}
	mean := float32(sum / n)
	var varSum float64
	for _, v := range x {
		d := float64(v - mean)
		varSum += d * d
	}
	invStd := float32(1.0 / math.Sqrt(float64(float32(varSum/n))+1e-7))
	for i := range x {
		x[i] = (x[i] - mean) * invStd
	}

	pad := stNFFT / 2 // 200
	padded := make([]float64, len(x)+2*pad)
	for i := range pad {
		idx := min(pad-i, len(x)-1)
		padded[i] = float64(x[idx])
	}
	for i, v := range x {
		padded[pad+i] = float64(v)
	}
	for i := range pad {
		idx := max(0, len(x)-2-i)
		padded[pad+len(x)+i] = float64(x[idx])
	}

	melSpec := make([]float64, stNMels*stTargetFrames)
	var magSq [stNFreqs]float64
	for frameIdx := range stTargetFrames {
		start := frameIdx * stHopLength
		winSlice := padded[start : start+stNFFT]
		for k := range stNFreqs {
			var re, im float64
			cRow := &windowedCos[k]
			sRow := &windowedSin[k]
			for i := range stNFFT {
				v := winSlice[i]
				re += v * cRow[i]
				im += v * sRow[i]
			}
			magSq[k] = re*re + im*im
		}
		for m := range stNMels {
			var acc float64
			row := m * stNFreqs
			for k := range stNFreqs {
				acc += melFilterbank[row+k] * magSq[k]
			}
			if acc < 1e-10 {
				acc = 1e-10
			}
			melSpec[m*stTargetFrames+frameIdx] = math.Log10(acc)
		}
	}

	maxVal := math.Inf(-1)
	for _, v := range melSpec {
		if v > maxVal {
			maxVal = v
		}
	}
	floor := maxVal - 8.0
	out := make([]float32, len(melSpec))
	for i, v := range melSpec {
		if v < floor {
			v = floor
		}
		out[i] = float32((v + 4.0) / 4.0)
	}
	return out
}

// PureGoEngine evaluates the SmartTurn v3.2 QDQ ONNX neural network in pure Go
// (CGO_ENABLED=0, zero external native libraries), serving as a cross-platform
// neural engine when native ONNX Runtime cdylibs are absent and powering the WASM host.
type PureGoEngine struct {
	consts map[string]stTensor
	nodes  []stNode
	outKey string
}

const (
	onnxDTFloat = 1
	onnxDTUint8 = 2
	onnxDTInt8  = 3
	onnxDTInt32 = 6
	onnxDTInt64 = 7
)

type stTensor struct {
	dt   int
	dims []int
	f32  []float32
	i64  []int64
}

type stNode struct {
	name    string
	op      string
	inputs  []string
	outputs []string
	attrs   map[string]any
}

var (
	defaultPureEngineOnce sync.Once
	defaultPureEngine     *PureGoEngine
	defaultPureEngineErr  error
)

func getEmbeddedPureGoEngine() (*PureGoEngine, error) {
	defaultPureEngineOnce.Do(func() {
		if len(embeddedModelBytes) == 0 {
			defaultPureEngineErr = errors.New("smart-turn ONNX model not embedded")
			return
		}
		defaultPureEngine, defaultPureEngineErr = NewPureGoEngine(embeddedModelBytes)
	})
	return defaultPureEngine, defaultPureEngineErr
}

// NewPureGoEngine parses a SmartTurn v3.x ONNX model from bytes and pre-folds constant
// weight DequantizeLinear nodes for fast per-turn inference.
func NewPureGoEngine(onnxBytes []byte) (*PureGoEngine, error) {
	graphBuf, err := stExtractField(onnxBytes, 7)
	if err != nil {
		return nil, fmt.Errorf("extract onnx graph: %w", err)
	}
	consts := make(map[string]stTensor)
	var allNodes []stNode
	var outKey string

	pos := 0
	for pos < len(graphBuf) {
		tag, next, err := stReadVarint(graphBuf, pos)
		if err != nil {
			return nil, err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, pos, err = stReadVarint(graphBuf, pos)
			if err != nil {
				return nil, err
			}
		case 1:
			pos += 8
		case 2:
			ln, npos, err := stReadVarint(graphBuf, pos)
			if err != nil {
				return nil, err
			}
			end := npos + int(ln)
			val := graphBuf[npos:end]
			switch fn {
			case 1: // NodeProto
				nd, err := stParseNode(val)
				if err != nil {
					return nil, err
				}
				allNodes = append(allNodes, nd)
			case 5: // TensorProto initializer
				name, t, err := stParseTensor(val)
				if err != nil {
					return nil, err
				}
				consts[name] = t
			case 12: // ValueInfoProto output
				if oName, err := stExtractStringField(val, 1); err == nil && oName != "" {
					outKey = oName
				}
			}
			pos = end
		case 5:
			pos += 4
		default:
			return nil, fmt.Errorf("unsupported wire type %d", wt)
		}
	}
	if outKey == "" {
		outKey = "logits"
	}

	// Constant-fold static nodes (especially weight DequantizeLinear) once at load time.
	var runtimeNodes []stNode
	for _, nd := range allNodes {
		allConst := len(nd.inputs) > 0
		for _, in := range nd.inputs {
			if in == "" {
				continue
			}
			if _, ok := consts[in]; !ok {
				allConst = false
				break
			}
		}
		if allConst {
			if res, err := evalSTNode(nd, consts); err == nil && len(res) == len(nd.outputs) {
				for i, o := range nd.outputs {
					consts[o] = res[i]
				}
				continue
			}
		}
		runtimeNodes = append(runtimeNodes, nd)
	}

	return &PureGoEngine{
		consts: consts,
		nodes:  runtimeNodes,
		outKey: outKey,
	}, nil
}

// PredictSamples computes Whisper Log-Mel features and runs SmartTurn v3.2 ONNX inference.
func (e *PureGoEngine) PredictSamples(samples []float32) (float32, error) {
	mel := ComputeWhisperLogMel(samples)
	return e.PredictMelFeatures(mel)
}

// PredictMelFeatures runs SmartTurn v3.2 ONNX inference on [1, 80, 800] Log-Mel features.
func (e *PureGoEngine) PredictMelFeatures(mel []float32) (float32, error) {
	if len(mel) != stNMels*stTargetFrames {
		return 0, fmt.Errorf("expected %d mel floats, got %d", stNMels*stTargetFrames, len(mel))
	}
	env := make(map[string]stTensor, len(e.consts)+len(e.nodes)+2)
	for k, v := range e.consts {
		env[k] = v
	}
	env["input_features"] = stTensor{
		dt:   onnxDTFloat,
		dims: []int{1, stNMels, stTargetFrames},
		f32:  mel,
	}

	for _, nd := range e.nodes {
		outs, err := evalSTNode(nd, env)
		if err != nil {
			return 0, fmt.Errorf("onnx node %s (%s): %w", nd.name, nd.op, err)
		}
		for i, o := range nd.outputs {
			if o != "" && i < len(outs) {
				env[o] = outs[i]
			}
		}
	}
	out, ok := env[e.outKey]
	if !ok || len(out.f32) == 0 {
		return 0, fmt.Errorf("missing output tensor %q", e.outKey)
	}
	return out.f32[0], nil
}

func evalSTNode(nd stNode, env map[string]stTensor) ([]stTensor, error) {
	get := func(i int) (stTensor, error) {
		if i >= len(nd.inputs) || nd.inputs[i] == "" {
			return stTensor{}, fmt.Errorf("missing input %d", i)
		}
		t, ok := env[nd.inputs[i]]
		if !ok {
			return stTensor{}, fmt.Errorf("tensor %q not found", nd.inputs[i])
		}
		return t, nil
	}

	switch nd.op {
	case "DequantizeLinear":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		sc, err := get(1)
		if err != nil {
			return nil, err
		}
		var zp stTensor
		if len(nd.inputs) > 2 && nd.inputs[2] != "" {
			zp, _ = get(2)
		}
		return []stTensor{opDequantizeLinear(x, sc, zp, attrInt(nd.attrs, "axis", 1))}, nil

	case "QuantizeLinear":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		sc, err := get(1)
		if err != nil {
			return nil, err
		}
		var zp stTensor
		if len(nd.inputs) > 2 && nd.inputs[2] != "" {
			zp, _ = get(2)
		}
		return []stTensor{opQuantizeLinear(x, sc, zp, attrInt(nd.attrs, "axis", 1))}, nil

	case "Conv":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		w, err := get(1)
		if err != nil {
			return nil, err
		}
		var b stTensor
		if len(nd.inputs) > 2 && nd.inputs[2] != "" {
			b, _ = get(2)
		}
		return []stTensor{opConv1D(x, w, b, nd.attrs)}, nil

	case "Add", "Mul", "Div":
		a, err := get(0)
		if err != nil {
			return nil, err
		}
		b, err := get(1)
		if err != nil {
			return nil, err
		}
		return []stTensor{opBinaryBroadcast(a, b, nd.op)}, nil

	case "MatMul":
		a, err := get(0)
		if err != nil {
			return nil, err
		}
		b, err := get(1)
		if err != nil {
			return nil, err
		}
		res, err := opMatMul(a, b)
		if err != nil {
			return nil, err
		}
		return []stTensor{res}, nil

	case "Gemm":
		a, err := get(0)
		if err != nil {
			return nil, err
		}
		b, err := get(1)
		if err != nil {
			return nil, err
		}
		var c stTensor
		if len(nd.inputs) > 2 && nd.inputs[2] != "" {
			c, _ = get(2)
		}
		return []stTensor{opGemm(a, b, c, nd.attrs)}, nil

	case "LayerNormalization":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		sc, err := get(1)
		if err != nil {
			return nil, err
		}
		var b stTensor
		if len(nd.inputs) > 2 && nd.inputs[2] != "" {
			b, _ = get(2)
		}
		return []stTensor{opLayerNorm(x, sc, b, attrInt(nd.attrs, "axis", -1), attrFloat(nd.attrs, "epsilon", 1e-5))}, nil

	case "Softmax":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		return []stTensor{opSoftmax(x, attrInt(nd.attrs, "axis", -1))}, nil

	case "Erf":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		out := make([]float32, len(x.f32))
		for i, v := range x.f32 {
			out[i] = float32(math.Erf(float64(v)))
		}
		return []stTensor{{dt: onnxDTFloat, dims: cloneInts(x.dims), f32: out}}, nil

	case "Tanh":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		out := make([]float32, len(x.f32))
		for i, v := range x.f32 {
			out[i] = float32(math.Tanh(float64(v)))
		}
		return []stTensor{{dt: onnxDTFloat, dims: cloneInts(x.dims), f32: out}}, nil

	case "Sigmoid":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		out := make([]float32, len(x.f32))
		for i, v := range x.f32 {
			out[i] = float32(1.0 / (1.0 + math.Exp(float64(-v))))
		}
		return []stTensor{{dt: onnxDTFloat, dims: cloneInts(x.dims), f32: out}}, nil

	case "Transpose":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		return []stTensor{opTranspose(x, attrInts(nd.attrs, "perm"))}, nil

	case "Reshape":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		sh, err := get(1)
		if err != nil {
			return nil, err
		}
		res, err := opReshape(x, sh.i64, attrInt(nd.attrs, "allowzero", 0) != 0)
		if err != nil {
			return nil, err
		}
		return []stTensor{res}, nil

	case "Shape":
		x, err := get(0)
		if err != nil {
			return nil, err
		}
		rank := len(x.dims)
		start := normAxisBound(attrInt(nd.attrs, "start", 0), rank)
		end := rank
		if _, hasEnd := nd.attrs["end"]; hasEnd {
			end = normAxisBound(attrInt(nd.attrs, "end", rank), rank)
		}
		if end < start {
			end = start
		}
		out := make([]int64, end-start)
		for i := start; i < end; i++ {
			out[i-start] = int64(x.dims[i])
		}
		return []stTensor{{dt: onnxDTInt64, dims: []int{len(out)}, i64: out}}, nil

	case "Gather":
		data, err := get(0)
		if err != nil {
			return nil, err
		}
		idx, err := get(1)
		if err != nil {
			return nil, err
		}
		return []stTensor{opGather(data, idx, attrInt(nd.attrs, "axis", 0))}, nil

	case "Slice":
		data, err := get(0)
		if err != nil {
			return nil, err
		}
		starts, err := get(1)
		if err != nil {
			return nil, err
		}
		ends, err := get(2)
		if err != nil {
			return nil, err
		}
		var axes, steps stTensor
		if len(nd.inputs) > 3 && nd.inputs[3] != "" {
			axes, _ = get(3)
		}
		if len(nd.inputs) > 4 && nd.inputs[4] != "" {
			steps, _ = get(4)
		}
		return []stTensor{opSlice(data, starts.i64, ends.i64, axes.i64, steps.i64)}, nil

	case "Concat":
		ins := make([]stTensor, 0, len(nd.inputs))
		for i := range nd.inputs {
			t, err := get(i)
			if err != nil {
				return nil, err
			}
			ins = append(ins, t)
		}
		return []stTensor{opConcat(ins, attrInt(nd.attrs, "axis", 0))}, nil

	case "ReduceSum":
		data, err := get(0)
		if err != nil {
			return nil, err
		}
		var axes []int64
		if len(nd.inputs) > 1 && nd.inputs[1] != "" {
			axT, err := get(1)
			if err == nil {
				axes = axT.i64
			}
		} else if aInts := attrInts(nd.attrs, "axes"); len(aInts) > 0 {
			for _, a := range aInts {
				axes = append(axes, int64(a))
			}
		}
		return []stTensor{opReduceSum(data, axes, attrInt(nd.attrs, "keepdims", 1) != 0)}, nil

	default:
		return nil, fmt.Errorf("unsupported op %q", nd.op)
	}
}

func cloneInts(s []int) []int {
	out := make([]int, len(s))
	copy(out, s)
	return out
}

func numel(dims []int) int {
	if len(dims) == 0 {
		return 1
	}
	n := 1
	for _, d := range dims {
		n *= d
	}
	return n
}

func stridesOf(dims []int) []int {
	st := make([]int, len(dims))
	cur := 1
	for i := len(dims) - 1; i >= 0; i-- {
		st[i] = cur
		cur *= max(1, dims[i])
	}
	return st
}

func normAxis(ax, rank int) int {
	if rank == 0 {
		return 0
	}
	if ax < 0 {
		ax += rank
	}
	return max(0, min(rank-1, ax))
}

func normAxisBound(ax, rank int) int {
	if ax < 0 {
		ax += rank
	}
	return max(0, min(rank, ax))
}

func opDequantizeLinear(x, sc, zp stTensor, axis int) stTensor {
	n := len(x.i64)
	out := make([]float32, n)
	if len(sc.f32) == 1 {
		s := sc.f32[0]
		var z float32
		if len(zp.i64) > 0 {
			z = float32(zp.i64[0])
		}
		for i, q := range x.i64 {
			out[i] = (float32(q) - z) * s
		}
		return stTensor{dt: onnxDTFloat, dims: cloneInts(x.dims), f32: out}
	}
	ax := normAxis(axis, len(x.dims))
	inner := 1
	for i := ax + 1; i < len(x.dims); i++ {
		inner *= x.dims[i]
	}
	ch := x.dims[ax]
	for i, q := range x.i64 {
		c := (i / inner) % ch
		var z float32
		if c < len(zp.i64) {
			z = float32(zp.i64[c])
		}
		out[i] = (float32(q) - z) * sc.f32[c]
	}
	return stTensor{dt: onnxDTFloat, dims: cloneInts(x.dims), f32: out}
}

func opQuantizeLinear(x, sc, zp stTensor, axis int) stTensor {
	n := len(x.f32)
	out := make([]int64, n)
	dt := onnxDTUint8
	minQ, maxQ := int64(0), int64(255)
	if zp.dt == onnxDTInt8 {
		dt = onnxDTInt8
		minQ, maxQ = -128, 127
	}
	if len(sc.f32) == 1 {
		invS := 1.0 / float64(sc.f32[0])
		var z int64
		if len(zp.i64) > 0 {
			z = zp.i64[0]
		}
		for i, v := range x.f32 {
			q := int64(math.RoundToEven(float64(v)*invS)) + z
			out[i] = max(minQ, min(maxQ, q))
		}
		return stTensor{dt: dt, dims: cloneInts(x.dims), i64: out}
	}
	ax := normAxis(axis, len(x.dims))
	inner := 1
	for i := ax + 1; i < len(x.dims); i++ {
		inner *= x.dims[i]
	}
	ch := x.dims[ax]
	for i, v := range x.f32 {
		c := (i / inner) % ch
		var z int64
		if c < len(zp.i64) {
			z = zp.i64[c]
		}
		q := int64(math.RoundToEven(float64(v)/float64(sc.f32[c]))) + z
		out[i] = max(minQ, min(maxQ, q))
	}
	return stTensor{dt: dt, dims: cloneInts(x.dims), i64: out}
}

func opConv1D(x, w, b stTensor, attrs map[string]any) stTensor {
	// x: [N, C_in, L], w: [C_out, C_in/group, K]
	batch, cIn, inLen := x.dims[0], x.dims[1], x.dims[2]
	cOut, cPerGrp, kSize := w.dims[0], w.dims[1], w.dims[2]
	group := max(1, attrInt(attrs, "group", 1))
	stride := 1
	if st := attrInts(attrs, "strides"); len(st) > 0 && st[0] > 0 {
		stride = st[0]
	}
	dilation := 1
	if dil := attrInts(attrs, "dilations"); len(dil) > 0 && dil[0] > 0 {
		dilation = dil[0]
	}
	padL, padR := 0, 0
	if pads := attrInts(attrs, "pads"); len(pads) >= 2 {
		padL, padR = pads[0], pads[1]
	} else if len(pads) == 1 {
		padL, padR = pads[0], pads[0]
	}

	outLen := (inLen+padL+padR-dilation*(kSize-1)-1)/stride + 1
	out := make([]float32, batch*cOut*outLen)
	cOutPerGrp := cOut / group

	for n := range batch {
		for g := range group {
			for ocg := range cOutPerGrp {
				oc := g*cOutPerGrp + ocg
				var bias float32
				if oc < len(b.f32) {
					bias = b.f32[oc]
				}
				for t := range outLen {
					acc := bias
					baseIn := t*stride - padL
					for icg := range cPerGrp {
						ic := g*cPerGrp + icg
						xBase := (n*cIn + ic) * inLen
						wBase := (oc*cPerGrp + icg) * kSize
						for k := range kSize {
							idx := baseIn + k*dilation
							if idx >= 0 && idx < inLen {
								acc += x.f32[xBase+idx] * w.f32[wBase+k]
							}
						}
					}
					out[(n*cOut+oc)*outLen+t] = acc
				}
			}
		}
	}
	return stTensor{dt: onnxDTFloat, dims: []int{batch, cOut, outLen}, f32: out}
}

func broadcastDims(a, b []int) []int {
	r := max(len(a), len(b))
	out := make([]int, r)
	for i := range r {
		da, db := 1, 1
		if ia := len(a) - r + i; ia >= 0 {
			da = a[ia]
		}
		if ib := len(b) - r + i; ib >= 0 {
			db = b[ib]
		}
		out[i] = max(da, db)
	}
	return out
}

func broadcastStrides(dims []int, targetRank int) []int {
	raw := stridesOf(dims)
	out := make([]int, targetRank)
	off := targetRank - len(dims)
	for i := range len(dims) {
		if dims[i] == 1 {
			out[off+i] = 0
		} else {
			out[off+i] = raw[i]
		}
	}
	return out
}

func opBinaryBroadcast(a, b stTensor, op string) stTensor {
	if a.dt == onnxDTFloat && b.dt == onnxDTFloat {
		if len(a.f32) == len(b.f32) && len(a.dims) == len(b.dims) {
			same := true
			for i := range a.dims {
				if a.dims[i] != b.dims[i] {
					same = false
					break
				}
			}
			if same {
				out := make([]float32, len(a.f32))
				switch op {
				case "Add":
					for i, av := range a.f32 {
						out[i] = av + b.f32[i]
					}
				case "Mul":
					for i, av := range a.f32 {
						out[i] = av * b.f32[i]
					}
				case "Div":
					for i, av := range a.f32 {
						out[i] = av / b.f32[i]
					}
				}
				return stTensor{dt: onnxDTFloat, dims: cloneInts(a.dims), f32: out}
			}
		}
		if len(b.f32) == 1 {
			s := b.f32[0]
			out := make([]float32, len(a.f32))
			switch op {
			case "Add":
				for i, av := range a.f32 {
					out[i] = av + s
				}
			case "Mul":
				for i, av := range a.f32 {
					out[i] = av * s
				}
			case "Div":
				inv := 1.0 / s
				for i, av := range a.f32 {
					out[i] = av * inv
				}
			}
			return stTensor{dt: onnxDTFloat, dims: cloneInts(a.dims), f32: out}
		}
		if len(a.f32) == 1 {
			s := a.f32[0]
			out := make([]float32, len(b.f32))
			switch op {
			case "Add":
				for i, bv := range b.f32 {
					out[i] = s + bv
				}
			case "Mul":
				for i, bv := range b.f32 {
					out[i] = s * bv
				}
			case "Div":
				for i, bv := range b.f32 {
					out[i] = s / bv
				}
			}
			return stTensor{dt: onnxDTFloat, dims: cloneInts(b.dims), f32: out}
		}
		if len(b.dims) == 1 && len(a.dims) > 0 && a.dims[len(a.dims)-1] == b.dims[0] {
			d := b.dims[0]
			out := make([]float32, len(a.f32))
			rows := len(a.f32) / d
			for r := range rows {
				aRow := a.f32[r*d : (r+1)*d]
				oRow := out[r*d : (r+1)*d]
				switch op {
				case "Add":
					for j, av := range aRow {
						oRow[j] = av + b.f32[j]
					}
				case "Mul":
					for j, av := range aRow {
						oRow[j] = av * b.f32[j]
					}
				case "Div":
					for j, av := range aRow {
						oRow[j] = av / b.f32[j]
					}
				}
			}
			return stTensor{dt: onnxDTFloat, dims: cloneInts(a.dims), f32: out}
		}
	}
	outDims := broadcastDims(a.dims, b.dims)
	total := numel(outDims)
	rank := len(outDims)
	outSt := stridesOf(outDims)
	aSt := broadcastStrides(a.dims, rank)
	bSt := broadcastStrides(b.dims, rank)

	if a.dt == onnxDTInt64 && b.dt == onnxDTInt64 {
		out := make([]int64, total)
		for idx := range total {
			rem := idx
			ia, ib := 0, 0
			for d := range rank {
				coord := rem / outSt[d]
				rem %= outSt[d]
				ia += coord * aSt[d]
				ib += coord * bSt[d]
			}
			switch op {
			case "Add":
				out[idx] = a.i64[ia] + b.i64[ib]
			case "Mul":
				out[idx] = a.i64[ia] * b.i64[ib]
			case "Div":
				out[idx] = a.i64[ia] / b.i64[ib]
			}
		}
		return stTensor{dt: onnxDTInt64, dims: outDims, i64: out}
	}

	out := make([]float32, total)
	for idx := range total {
		rem := idx
		ia, ib := 0, 0
		for d := range rank {
			coord := rem / outSt[d]
			rem %= outSt[d]
			ia += coord * aSt[d]
			ib += coord * bSt[d]
		}
		switch op {
		case "Add":
			out[idx] = a.f32[ia] + b.f32[ib]
		case "Mul":
			out[idx] = a.f32[ia] * b.f32[ib]
		case "Div":
			out[idx] = a.f32[ia] / b.f32[ib]
		}
	}
	return stTensor{dt: onnxDTFloat, dims: outDims, f32: out}
}

func opMatMul(a, b stTensor) (stTensor, error) {
	if len(a.dims) < 2 || len(b.dims) < 2 {
		return stTensor{}, fmt.Errorf("matmul requires >=2D tensors, got %v x %v", a.dims, b.dims)
	}
	m, k := a.dims[len(a.dims)-2], a.dims[len(a.dims)-1]
	kb, n := b.dims[len(b.dims)-2], b.dims[len(b.dims)-1]
	if k != kb {
		return stTensor{}, fmt.Errorf("matmul inner dim mismatch %d != %d", k, kb)
	}
	aBatchDims := a.dims[:len(a.dims)-2]
	bBatchDims := b.dims[:len(b.dims)-2]
	batchDims := broadcastDims(aBatchDims, bBatchDims)
	batches := numel(batchDims)

	outDims := append(cloneInts(batchDims), m, n)
	out := make([]float32, batches*m*n)

	bRank := len(batchDims)
	bOutSt := stridesOf(batchDims)
	aBSt := broadcastStrides(aBatchDims, bRank)
	bBSt := broadcastStrides(bBatchDims, bRank)

	mk := m * k
	kn := k * n
	mn := m * n

	for bi := range batches {
		rem := bi
		ia, ib := 0, 0
		for d := range bRank {
			coord := rem / bOutSt[d]
			rem %= bOutSt[d]
			ia += coord * aBSt[d]
			ib += coord * bBSt[d]
		}
		aSlice := a.f32[ia*mk : (ia+1)*mk]
		bSlice := b.f32[ib*kn : (ib+1)*kn]
		oSlice := out[bi*mn : (bi+1)*mn]

		for i := range m {
			aRow := aSlice[i*k : (i+1)*k]
			oRow := oSlice[i*n : (i+1)*n]
			for p, av := range aRow {
				if av == 0 {
					continue
				}
				bRow := bSlice[p*n : (p+1)*n]
				for j, bv := range bRow {
					oRow[j] += av * bv
				}
			}
		}
	}
	return stTensor{dt: onnxDTFloat, dims: outDims, f32: out}, nil
}

func opGemm(a, b, c stTensor, attrs map[string]any) stTensor {
	transA := attrInt(attrs, "transA", 0) != 0
	transB := attrInt(attrs, "transB", 0) != 0
	alpha := attrFloat(attrs, "alpha", 1.0)
	beta := attrFloat(attrs, "beta", 1.0)

	m, k := a.dims[0], a.dims[1]
	if transA {
		m, k = a.dims[1], a.dims[0]
	}
	n := b.dims[1]
	if transB {
		n = b.dims[0]
	}

	out := make([]float32, m*n)
	for i := range m {
		for j := range n {
			var sum float32
			for p := range k {
				av := a.f32[i*k+p]
				if transA {
					av = a.f32[p*m+i]
				}
				bv := b.f32[p*n+j]
				if transB {
					bv = b.f32[j*k+p]
				}
				sum += av * bv
			}
			val := alpha * sum
			if len(c.f32) > 0 && beta != 0 {
				var cv float32
				switch {
				case len(c.f32) == 1:
					cv = c.f32[0]
				case len(c.f32) == n:
					cv = c.f32[j]
				case len(c.f32) == m*n:
					cv = c.f32[i*n+j]
				}
				val += beta * cv
			}
			out[i*n+j] = val
		}
	}
	return stTensor{dt: onnxDTFloat, dims: []int{m, n}, f32: out}
}

func opLayerNorm(x, sc, b stTensor, axis int, eps float32) stTensor {
	ax := normAxis(axis, len(x.dims))
	outer := 1
	for i := 0; i < ax; i++ {
		outer *= x.dims[i]
	}
	normSize := 1
	for i := ax; i < len(x.dims); i++ {
		normSize *= x.dims[i]
	}
	out := make([]float32, len(x.f32))
	for o := range outer {
		slice := x.f32[o*normSize : (o+1)*normSize]
		oSlice := out[o*normSize : (o+1)*normSize]
		var sum float64
		for _, v := range slice {
			sum += float64(v)
		}
		mean := sum / float64(normSize)
		var vSum float64
		for _, v := range slice {
			d := float64(v) - mean
			vSum += d * d
		}
		invStd := 1.0 / math.Sqrt(vSum/float64(normSize)+float64(eps))
		for i, v := range slice {
			norm := float32((float64(v) - mean) * invStd)
			if i < len(sc.f32) {
				norm *= sc.f32[i]
			}
			if i < len(b.f32) {
				norm += b.f32[i]
			}
			oSlice[i] = norm
		}
	}
	return stTensor{dt: onnxDTFloat, dims: cloneInts(x.dims), f32: out}
}

func opSoftmax(x stTensor, axis int) stTensor {
	ax := normAxis(axis, len(x.dims))
	outer := 1
	for i := 0; i < ax; i++ {
		outer *= x.dims[i]
	}
	dim := x.dims[ax]
	inner := 1
	for i := ax + 1; i < len(x.dims); i++ {
		inner *= x.dims[i]
	}
	out := make([]float32, len(x.f32))
	for o := range outer {
		for in := range inner {
			base := o*dim*inner + in
			maxV := float32(math.Inf(-1))
			for d := range dim {
				if v := x.f32[base+d*inner]; v > maxV {
					maxV = v
				}
			}
			var sum float64
			for d := range dim {
				e := math.Exp(float64(x.f32[base+d*inner] - maxV))
				out[base+d*inner] = float32(e)
				sum += e
			}
			inv := float32(1.0 / sum)
			for d := range dim {
				out[base+d*inner] *= inv
			}
		}
	}
	return stTensor{dt: onnxDTFloat, dims: cloneInts(x.dims), f32: out}
}

func opTranspose(x stTensor, perm []int) stTensor {
	rank := len(x.dims)
	if len(perm) != rank {
		perm = make([]int, rank)
		for i := range rank {
			perm[i] = rank - 1 - i
		}
	}
	outDims := make([]int, rank)
	for i, p := range perm {
		outDims[i] = x.dims[p]
	}
	inSt := stridesOf(x.dims)
	outSt := stridesOf(outDims)
	total := numel(outDims)

	if x.dt == onnxDTInt64 {
		out := make([]int64, total)
		for idx := range total {
			rem := idx
			src := 0
			for d := range rank {
				coord := rem / outSt[d]
				rem %= outSt[d]
				src += coord * inSt[perm[d]]
			}
			out[idx] = x.i64[src]
		}
		return stTensor{dt: onnxDTInt64, dims: outDims, i64: out}
	}
	out := make([]float32, total)
	for idx := range total {
		rem := idx
		src := 0
		for d := range rank {
			coord := rem / outSt[d]
			rem %= outSt[d]
			src += coord * inSt[perm[d]]
		}
		out[idx] = x.f32[src]
	}
	return stTensor{dt: onnxDTFloat, dims: outDims, f32: out}
}

func opReshape(x stTensor, shape []int64, allowZero bool) (stTensor, error) {
	total := numel(x.dims)
	outDims := make([]int, len(shape))
	negIdx := -1
	known := 1
	for i, s := range shape {
		switch {
		case s == 0 && !allowZero:
			if i < len(x.dims) {
				outDims[i] = x.dims[i]
			} else {
				outDims[i] = 1
			}
			known *= outDims[i]
		case s == -1:
			negIdx = i
		default:
			outDims[i] = int(s)
			known *= max(1, outDims[i])
		}
	}
	if negIdx >= 0 {
		outDims[negIdx] = total / max(1, known)
	}
	if numel(outDims) != total {
		return stTensor{}, fmt.Errorf("reshape %v -> %v element mismatch (%d)", x.dims, outDims, total)
	}
	return stTensor{dt: x.dt, dims: outDims, f32: x.f32, i64: x.i64}, nil
}

func opGather(data, idx stTensor, axis int) stTensor {
	ax := normAxis(axis, len(data.dims))
	outDims := make([]int, 0, len(data.dims)-1+len(idx.dims))
	outDims = append(outDims, data.dims[:ax]...)
	outDims = append(outDims, idx.dims...)
	outDims = append(outDims, data.dims[ax+1:]...)

	outer := numel(data.dims[:ax])
	axDim := data.dims[ax]
	inner := numel(data.dims[ax+1:])
	nIdx := len(idx.i64)

	if data.dt == onnxDTInt64 {
		out := make([]int64, outer*nIdx*inner)
		for o := range outer {
			for i, k := range idx.i64 {
				ki := int(k)
				if ki < 0 {
					ki += axDim
				}
				src := (o*axDim + ki) * inner
				dst := (o*nIdx + i) * inner
				copy(out[dst:dst+inner], data.i64[src:src+inner])
			}
		}
		return stTensor{dt: onnxDTInt64, dims: outDims, i64: out}
	}
	out := make([]float32, outer*nIdx*inner)
	for o := range outer {
		for i, k := range idx.i64 {
			ki := int(k)
			if ki < 0 {
				ki += axDim
			}
			src := (o*axDim + ki) * inner
			dst := (o*nIdx + i) * inner
			copy(out[dst:dst+inner], data.f32[src:src+inner])
		}
	}
	return stTensor{dt: data.dt, dims: outDims, f32: out}
}

func opSlice(data stTensor, starts, ends, axes, steps []int64) stTensor {
	rank := len(data.dims)
	sBounds := make([]int, rank)
	eBounds := cloneInts(data.dims)
	stSteps := make([]int, rank)
	for i := range rank {
		stSteps[i] = 1
	}

	for i := range starts {
		ax := i
		if i < len(axes) {
			ax = normAxis(int(axes[i]), rank)
		}
		dim := data.dims[ax]
		step := 1
		if i < len(steps) && steps[i] != 0 {
			step = int(steps[i])
		}
		stSteps[ax] = step

		sv := starts[i]
		if sv < 0 {
			sv += int64(dim)
		}
		ev := ends[i]
		if ev < 0 {
			ev += int64(dim)
		}
		sBounds[ax] = int(max(0, min(int64(dim), sv)))
		eBounds[ax] = int(max(0, min(int64(dim), ev)))
	}

	outDims := make([]int, rank)
	for d := range rank {
		span := max(0, eBounds[d]-sBounds[d])
		step := max(1, stSteps[d])
		outDims[d] = (span + step - 1) / step
	}
	inSt := stridesOf(data.dims)
	outSt := stridesOf(outDims)
	total := numel(outDims)

	if data.dt == onnxDTInt64 {
		out := make([]int64, total)
		for idx := range total {
			rem := idx
			src := 0
			for d := range rank {
				c := rem / outSt[d]
				rem %= outSt[d]
				src += (sBounds[d] + c*stSteps[d]) * inSt[d]
			}
			out[idx] = data.i64[src]
		}
		return stTensor{dt: onnxDTInt64, dims: outDims, i64: out}
	}
	out := make([]float32, total)
	for idx := range total {
		rem := idx
		src := 0
		for d := range rank {
			c := rem / outSt[d]
			rem %= outSt[d]
			src += (sBounds[d] + c*stSteps[d]) * inSt[d]
		}
		out[idx] = data.f32[src]
	}
	return stTensor{dt: data.dt, dims: outDims, f32: out}
}

func opConcat(ins []stTensor, axis int) stTensor {
	rank := len(ins[0].dims)
	ax := normAxis(axis, rank)
	outDims := cloneInts(ins[0].dims)
	totalAx := 0
	for _, t := range ins {
		totalAx += t.dims[ax]
	}
	outDims[ax] = totalAx
	outer := numel(outDims[:ax])
	inner := numel(outDims[ax+1:])

	if ins[0].dt == onnxDTInt64 {
		out := make([]int64, numel(outDims))
		for o := range outer {
			off := 0
			for _, t := range ins {
				chunk := t.dims[ax] * inner
				copy(out[o*totalAx*inner+off:], t.i64[o*chunk:(o+1)*chunk])
				off += chunk
			}
		}
		return stTensor{dt: onnxDTInt64, dims: outDims, i64: out}
	}
	out := make([]float32, numel(outDims))
	for o := range outer {
		off := 0
		for _, t := range ins {
			chunk := t.dims[ax] * inner
			copy(out[o*totalAx*inner+off:], t.f32[o*chunk:(o+1)*chunk])
			off += chunk
		}
	}
	return stTensor{dt: ins[0].dt, dims: outDims, f32: out}
}

func opReduceSum(data stTensor, axes []int64, keepDims bool) stTensor {
	rank := len(data.dims)
	reduced := make([]bool, rank)
	if len(axes) == 0 {
		for i := range rank {
			reduced[i] = true
		}
	} else {
		for _, a := range axes {
			reduced[normAxis(int(a), rank)] = true
		}
	}
	var outDims []int
	keepShape := make([]int, rank)
	for d := range rank {
		if reduced[d] {
			keepShape[d] = 1
			if keepDims {
				outDims = append(outDims, 1)
			}
		} else {
			keepShape[d] = data.dims[d]
			outDims = append(outDims, data.dims[d])
		}
	}
	inSt := stridesOf(data.dims)
	keepSt := stridesOf(keepShape)
	out := make([]float32, numel(keepShape))
	inTotal := numel(data.dims)
	for idx := range inTotal {
		rem := idx
		dst := 0
		for d := range rank {
			c := rem / inSt[d]
			rem %= inSt[d]
			if !reduced[d] {
				dst += c * keepSt[d]
			}
		}
		out[dst] += data.f32[idx]
	}
	return stTensor{dt: onnxDTFloat, dims: outDims, f32: out}
}

// Protobuf wire parsers for ONNX ModelProto / GraphProto / NodeProto / TensorProto.
func stReadVarint(buf []byte, pos int) (uint64, int, error) {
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
	return 0, pos, errors.New("unexpected EOF")
}

func stExtractField(buf []byte, target uint64) ([]byte, error) {
	pos := 0
	for pos < len(buf) {
		tag, next, err := stReadVarint(buf, pos)
		if err != nil {
			return nil, err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, pos, _ = stReadVarint(buf, pos)
		case 1:
			pos += 8
		case 2:
			ln, npos, err := stReadVarint(buf, pos)
			if err != nil {
				return nil, err
			}
			end := npos + int(ln)
			if fn == target {
				return buf[npos:end], nil
			}
			pos = end
		case 5:
			pos += 4
		}
	}
	return nil, fmt.Errorf("field %d not found", target)
}

func stExtractStringField(buf []byte, target uint64) (string, error) {
	b, err := stExtractField(buf, target)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func stParseNode(buf []byte) (stNode, error) {
	nd := stNode{attrs: make(map[string]any)}
	pos := 0
	for pos < len(buf) {
		tag, next, err := stReadVarint(buf, pos)
		if err != nil {
			return nd, err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			_, pos, _ = stReadVarint(buf, pos)
		case 1:
			pos += 8
		case 2:
			ln, npos, err := stReadVarint(buf, pos)
			if err != nil {
				return nd, err
			}
			end := npos + int(ln)
			val := buf[npos:end]
			switch fn {
			case 1:
				nd.inputs = append(nd.inputs, string(val))
			case 2:
				nd.outputs = append(nd.outputs, string(val))
			case 3:
				nd.name = string(val)
			case 4:
				nd.op = string(val)
			case 5:
				k, v := stParseAttr(val)
				if k != "" {
					nd.attrs[k] = v
				}
			}
			pos = end
		case 5:
			pos += 4
		}
	}
	return nd, nil
}

func stParseAttr(buf []byte) (string, any) {
	var name string
	var fVal *float32
	var iVal *int
	var sVal *string
	var ints []int

	pos := 0
	for pos < len(buf) {
		tag, next, err := stReadVarint(buf, pos)
		if err != nil {
			break
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			v, npos, _ := stReadVarint(buf, pos)
			pos = npos
			switch fn {
			case 3: // int64 i
				iv := int(int64(v))
				iVal = &iv
			case 8: // repeated int64 ints (unpacked)
				ints = append(ints, int(int64(v)))
			}
		case 1:
			pos += 8
		case 2:
			ln, npos, err := stReadVarint(buf, pos)
			if err != nil {
				return name, nil
			}
			end := npos + int(ln)
			val := buf[npos:end]
			switch fn {
			case 1:
				name = string(val)
			case 4:
				sv := string(val)
				sVal = &sv
			case 8: // packed repeated int64 ints
				p := 0
				for p < len(val) {
					iv, np, err := stReadVarint(val, p)
					if err != nil {
						break
					}
					ints = append(ints, int(int64(iv)))
					p = np
				}
			}
			pos = end
		case 5:
			if fn == 2 && pos+4 <= len(buf) {
				fv := math.Float32frombits(binary.LittleEndian.Uint32(buf[pos:]))
				fVal = &fv
			}
			pos += 4
		}
	}
	switch {
	case fVal != nil:
		return name, *fVal
	case iVal != nil:
		return name, *iVal
	case len(ints) > 0:
		return name, ints
	case sVal != nil:
		return name, *sVal
	default:
		return name, nil
	}
}

func attrInt(m map[string]any, key string, def int) int {
	if v, ok := m[key].(int); ok {
		return v
	}
	return def
}

func attrFloat(m map[string]any, key string, def float32) float32 {
	if v, ok := m[key].(float32); ok {
		return v
	}
	return def
}

func attrInts(m map[string]any, key string) []int {
	if v, ok := m[key].([]int); ok {
		return v
	}
	return nil
}

func stParseTensor(buf []byte) (string, stTensor, error) {
	var name string
	var t stTensor
	var rawData []byte
	var i32Vals []int32
	t.dt = onnxDTFloat

	pos := 0
	for pos < len(buf) {
		tag, next, err := stReadVarint(buf, pos)
		if err != nil {
			return "", t, err
		}
		pos = next
		fn, wt := tag>>3, tag&7
		switch wt {
		case 0:
			v, npos, _ := stReadVarint(buf, pos)
			pos = npos
			switch fn {
			case 1:
				t.dims = append(t.dims, int(v))
			case 2:
				t.dt = int(v)
			case 5:
				i32Vals = append(i32Vals, int32(uint32(v)))
			case 7:
				t.i64 = append(t.i64, int64(v))
			}
		case 1:
			pos += 8
		case 2:
			ln, npos, err := stReadVarint(buf, pos)
			if err != nil {
				return "", t, err
			}
			end := npos + int(ln)
			val := buf[npos:end]
			switch fn {
			case 1: // packed dims
				p := 0
				for p < len(val) {
					dv, np, err := stReadVarint(val, p)
					if err != nil {
						break
					}
					t.dims = append(t.dims, int(dv))
					p = np
				}
			case 4: // packed float_data
				for i := 0; i+4 <= len(val); i += 4 {
					t.f32 = append(t.f32, math.Float32frombits(binary.LittleEndian.Uint32(val[i:])))
				}
			case 5: // packed int32_data
				p := 0
				for p < len(val) {
					iv, np, err := stReadVarint(val, p)
					if err != nil {
						break
					}
					i32Vals = append(i32Vals, int32(uint32(iv)))
					p = np
				}
			case 7: // packed int64_data
				p := 0
				for p < len(val) {
					iv, np, err := stReadVarint(val, p)
					if err != nil {
						break
					}
					t.i64 = append(t.i64, int64(iv))
					p = np
				}
			case 8:
				name = string(val)
			case 9:
				rawData = val
			}
			pos = end
		case 5:
			if fn == 4 && pos+4 <= len(buf) {
				t.f32 = append(t.f32, math.Float32frombits(binary.LittleEndian.Uint32(buf[pos:])))
			}
			pos += 4
		}
	}

	if len(rawData) > 0 {
		switch t.dt {
		case onnxDTFloat:
			t.f32 = make([]float32, len(rawData)/4)
			for i := range t.f32 {
				t.f32[i] = math.Float32frombits(binary.LittleEndian.Uint32(rawData[i*4:]))
			}
		case onnxDTUint8:
			t.i64 = make([]int64, len(rawData))
			for i, b := range rawData {
				t.i64[i] = int64(b)
			}
		case onnxDTInt8:
			t.i64 = make([]int64, len(rawData))
			for i, b := range rawData {
				t.i64[i] = int64(int8(b))
			}
		case onnxDTInt32:
			t.i64 = make([]int64, len(rawData)/4)
			for i := range t.i64 {
				t.i64[i] = int64(int32(binary.LittleEndian.Uint32(rawData[i*4:])))
			}
		case onnxDTInt64:
			t.i64 = make([]int64, len(rawData)/8)
			for i := range t.i64 {
				t.i64[i] = int64(binary.LittleEndian.Uint64(rawData[i*8:]))
			}
		}
	} else if len(i32Vals) > 0 && len(t.i64) == 0 {
		t.i64 = make([]int64, len(i32Vals))
		for i, v := range i32Vals {
			switch t.dt {
			case onnxDTUint8:
				t.i64[i] = int64(uint8(v))
			case onnxDTInt8:
				t.i64[i] = int64(int8(v))
			default:
				t.i64[i] = int64(v)
			}
		}
	}
	return name, t, nil
}
