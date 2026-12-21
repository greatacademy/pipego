use std::collections::HashMap;

use prost::Message;

const SILERO_CONTEXT_16K: usize = 64;
const SILERO_CHUNK_16K: usize = 512;
const SILERO_HIDDEN: usize = 128;

// Minimal ONNX protobuf definitions needed to extract constant float tensors
// from `silero_vad.onnx` without pulling in `tract-onnx` or `getrandom`.
#[derive(Clone, PartialEq, Message)]
struct ModelProto {
    #[prost(message, optional, tag = "7")]
    graph: Option<GraphProto>,
}

#[derive(Clone, PartialEq, Message)]
struct GraphProto {
    #[prost(message, repeated, tag = "1")]
    node: Vec<NodeProto>,
}

#[derive(Clone, PartialEq, Message)]
struct NodeProto {
    #[prost(string, repeated, tag = "2")]
    output: Vec<String>,
    #[prost(string, tag = "3")]
    name: String,
    #[prost(string, tag = "4")]
    op_type: String,
    #[prost(message, repeated, tag = "5")]
    attribute: Vec<AttributeProto>,
}

#[derive(Clone, PartialEq, Message)]
struct AttributeProto {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, optional, tag = "5")]
    t: Option<TensorProto>,
    #[prost(message, optional, tag = "6")]
    g: Option<GraphProto>,
    #[prost(int32, tag = "20")]
    attr_type: i32,
}

#[derive(Clone, PartialEq, Message)]
struct TensorProto {
    #[prost(int64, repeated, tag = "1")]
    dims: Vec<i64>,
    #[prost(float, repeated, tag = "4")]
    float_data: Vec<f32>,
    #[prost(string, tag = "8")]
    name: String,
    #[prost(bytes = "vec", tag = "9")]
    raw_data: Vec<u8>,
}

const ATTR_TYPE_TENSOR: i32 = 4;
const ATTR_TYPE_GRAPH: i32 = 5;

type TensorMap = HashMap<String, (Vec<f32>, Vec<usize>)>;

struct Conv1d {
    weight: Vec<f32>, // [out_ch, in_ch, kernel]
    bias: Vec<f32>,   // [out_ch] (may be empty for STFT)
    out_ch: usize,
    in_ch: usize,
    kernel: usize,
    stride: usize,
    padding: usize,
}

impl Conv1d {
    fn forward(&self, input: &[f32], in_len: usize, relu: bool) -> (Vec<f32>, usize) {
        let out_len = (in_len + 2 * self.padding - self.kernel) / self.stride + 1;
        let mut out = vec![0.0f32; self.out_ch * out_len];

        for oc in 0..self.out_ch {
            let b = if self.bias.is_empty() {
                0.0
            } else {
                self.bias[oc]
            };
            for t in 0..out_len {
                let mut acc = b;
                let base_in = (t * self.stride) as isize - self.padding as isize;
                for ic in 0..self.in_ch {
                    let w_off = (oc * self.in_ch + ic) * self.kernel;
                    let x_off = ic * in_len;
                    for k in 0..self.kernel {
                        let idx = base_in + k as isize;
                        if idx >= 0 && (idx as usize) < in_len {
                            acc += self.weight[w_off + k] * input[x_off + idx as usize];
                        }
                    }
                }
                if relu && acc < 0.0 {
                    acc = 0.0;
                }
                out[oc * out_len + t] = acc;
            }
        }
        (out, out_len)
    }
}

fn tensor_to_f32_vec(t: &TensorProto) -> Result<(Vec<f32>, Vec<usize>), String> {
    let dims: Vec<usize> = t.dims.iter().map(|&d| d as usize).collect();
    if !t.float_data.is_empty() {
        return Ok((t.float_data.clone(), dims));
    }
    if !t.raw_data.is_empty() {
        if !t.raw_data.len().is_multiple_of(4) {
            return Err(format!("tensor {} raw_data not 4-byte aligned", t.name));
        }
        let data = t
            .raw_data
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| f32::from_le_bytes(*c))
            .collect();
        return Ok((data, dims));
    }
    Err(format!("tensor {} has no float data", t.name))
}

fn collect_16k_constants(graph: &GraphProto) -> Result<TensorMap, String> {
    let mut map = HashMap::new();
    for node in &graph.node {
        if node.op_type == "Constant" && !node.output.is_empty() {
            for attr in &node.attribute {
                if attr.name == "value"
                    && attr.attr_type == ATTR_TYPE_TENSOR
                    && let Some(t) = &attr.t
                    && let Ok(parsed) = tensor_to_f32_vec(t)
                {
                    map.insert(node.output[0].clone(), parsed);
                }
            }
        }
        if node.op_type == "If" && node.name == "If_0" {
            for attr in &node.attribute {
                if attr.name == "then_branch"
                    && attr.attr_type == ATTR_TYPE_GRAPH
                    && let Some(sub) = &attr.g
                {
                    map.extend(collect_16k_constants(sub)?);
                }
            }
        }
    }
    Ok(map)
}

fn find_tensor(consts: &TensorMap, suffix: &str) -> Result<(Vec<f32>, Vec<usize>), String> {
    for (k, v) in consts {
        if k.ends_with(suffix) {
            return Ok(v.clone());
        }
    }
    Err(format!("missing silero tensor ending with {suffix}"))
}

fn build_conv(
    consts: &TensorMap,
    w_suffix: &str,
    b_suffix: Option<&str>,
    stride: usize,
    padding: usize,
) -> Result<Conv1d, String> {
    let (weight, dims) = find_tensor(consts, w_suffix)?;
    if dims.len() != 3 {
        return Err(format!(
            "expected 3D conv weight for {w_suffix}, got {dims:?}"
        ));
    }
    let bias = match b_suffix {
        Some(bs) => find_tensor(consts, bs)?.0,
        None => Vec::new(),
    };
    Ok(Conv1d {
        weight,
        bias,
        out_ch: dims[0],
        in_ch: dims[1],
        kernel: dims[2],
        stride,
        padding,
    })
}

/// Pure-Rust Silero VAD v5 (16kHz) runner loading official weights directly from `silero_vad.onnx`.
pub struct SileroVad {
    stft: Conv1d,
    enc0: Conv1d,
    enc1: Conv1d,
    enc2: Conv1d,
    enc3: Conv1d,
    w_ih: Vec<f32>,  // [512, 128]
    w_hh: Vec<f32>,  // [512, 128]
    b_ih: Vec<f32>,  // [512]
    b_hh: Vec<f32>,  // [512]
    dec_w: Vec<f32>, // [1, 128, 1]
    dec_b: f32,
    h: [f32; SILERO_HIDDEN],
    c: [f32; SILERO_HIDDEN],
    context: [f32; SILERO_CONTEXT_16K],
}

impl SileroVad {
    /// Parses official `silero_vad.onnx` bytes and builds the 16kHz pure-Rust VAD runner.
    pub fn from_onnx_bytes(model_bytes: &[u8]) -> Result<Self, String> {
        let proto =
            ModelProto::decode(model_bytes).map_err(|e| format!("decode onnx proto: {e}"))?;
        let graph = proto
            .graph
            .as_ref()
            .ok_or_else(|| "onnx model missing graph".to_string())?;
        let consts = collect_16k_constants(graph)?;

        let stft = build_conv(&consts, "stft.forward_basis_buffer", None, 128, 0)?;
        let enc0 = build_conv(
            &consts,
            "encoder.0.reparam_conv.weight",
            Some("encoder.0.reparam_conv.bias"),
            1,
            1,
        )?;
        let enc1 = build_conv(
            &consts,
            "encoder.1.reparam_conv.weight",
            Some("encoder.1.reparam_conv.bias"),
            2,
            1,
        )?;
        let enc2 = build_conv(
            &consts,
            "encoder.2.reparam_conv.weight",
            Some("encoder.2.reparam_conv.bias"),
            2,
            1,
        )?;
        let enc3 = build_conv(
            &consts,
            "encoder.3.reparam_conv.weight",
            Some("encoder.3.reparam_conv.bias"),
            1,
            1,
        )?;

        let (w_ih, _) = find_tensor(&consts, "decoder.rnn.weight_ih")?;
        let (w_hh, _) = find_tensor(&consts, "decoder.rnn.weight_hh")?;
        let (b_ih, _) = find_tensor(&consts, "decoder.rnn.bias_ih")?;
        let (b_hh, _) = find_tensor(&consts, "decoder.rnn.bias_hh")?;
        let (dec_w, _) = find_tensor(&consts, "decoder.decoder.2.weight")?;
        let (dec_b_vec, _) = find_tensor(&consts, "decoder.decoder.2.bias")?;
        let dec_b = *dec_b_vec.first().unwrap_or(&0.0);

        Ok(Self {
            stft,
            enc0,
            enc1,
            enc2,
            enc3,
            w_ih,
            w_hh,
            b_ih,
            b_hh,
            dec_w,
            dec_b,
            h: [0.0; SILERO_HIDDEN],
            c: [0.0; SILERO_HIDDEN],
            context: [0.0; SILERO_CONTEXT_16K],
        })
    }

    /// Resets recurrent hidden state and context window.
    pub fn reset(&mut self) {
        self.h.fill(0.0);
        self.c.fill(0.0);
        self.context.fill(0.0);
    }

    fn forward_chunk(&mut self, chunk_512: &[f32]) -> f32 {
        let mut x = [0.0f32; SILERO_CONTEXT_16K + SILERO_CHUNK_16K];
        x[..SILERO_CONTEXT_16K].copy_from_slice(&self.context);
        let n = chunk_512.len().min(SILERO_CHUNK_16K);
        x[SILERO_CONTEXT_16K..SILERO_CONTEXT_16K + n].copy_from_slice(&chunk_512[..n]);
        self.context
            .copy_from_slice(&x[x.len() - SILERO_CONTEXT_16K..]);

        // Reflection-pad right by 64 samples -> 640 samples.
        let mut padded = [0.0f32; 640];
        padded[..576].copy_from_slice(&x);
        for i in 0..64 {
            padded[576 + i] = x[574 - i];
        }

        // STFT Conv1d -> [258, 4], magnitude -> [129, 4].
        let (stft_out, frames) = self.stft.forward(&padded, padded.len(), false);
        let bins = self.stft.out_ch / 2;
        let mut mag = vec![0.0f32; bins * frames];
        for b in 0..bins {
            for t in 0..frames {
                let re = stft_out[b * frames + t];
                let im = stft_out[(b + bins) * frames + t];
                mag[b * frames + t] = (re * re + im * im).sqrt();
            }
        }

        // 4-stage Conv1d + ReLU encoder -> [128, 1].
        let (y, l) = self.enc0.forward(&mag, frames, true);
        let (y, l) = self.enc1.forward(&y, l, true);
        let (y, l) = self.enc2.forward(&y, l, true);
        let (y, _) = self.enc3.forward(&y, l, true);

        // LSTMCell (hidden = 128, gate order: i, f, g, o).
        let mut gates = [0.0f32; 4 * SILERO_HIDDEN];
        for (r, gate) in gates.iter_mut().enumerate() {
            let mut sum = self.b_ih[r] + self.b_hh[r];
            let row_off = r * SILERO_HIDDEN;
            for (k, &yk) in y.iter().enumerate().take(SILERO_HIDDEN) {
                sum += self.w_ih[row_off + k] * yk + self.w_hh[row_off + k] * self.h[k];
            }
            *gate = sum;
        }

        for k in 0..SILERO_HIDDEN {
            let i = sigmoid(gates[k]);
            let f = sigmoid(gates[SILERO_HIDDEN + k]);
            let g = gates[2 * SILERO_HIDDEN + k].tanh();
            let o = sigmoid(gates[3 * SILERO_HIDDEN + k]);
            self.c[k] = f * self.c[k] + i * g;
            self.h[k] = o * self.c[k].tanh();
        }

        // Decoder: ReLU(h) -> 1x1 Conv(128 -> 1) -> Sigmoid.
        let mut logit = self.dec_b;
        for k in 0..SILERO_HIDDEN {
            let act = self.h[k].max(0.0);
            logit += self.dec_w[k] * act;
        }
        sigmoid(logit)
    }

    /// Runs Silero VAD on 16kHz mono PCM16 audio (512 samples = 32ms per chunk)
    /// and returns the maximum speech probability in `[0.0, 1.0]`.
    pub fn process_pcm16_16k(&mut self, pcm: &[u8]) -> Result<f32, String> {
        let samples: Vec<f32> = pcm
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| i16::from_le_bytes(*c) as f32 / 32768.0)
            .collect();
        if samples.is_empty() {
            return Ok(0.0);
        }
        let mut max_prob = 0.0f32;
        for chunk in samples.chunks(SILERO_CHUNK_16K) {
            let p = self.forward_chunk(chunk);
            if p > max_prob {
                max_prob = p;
            }
        }
        Ok(max_prob)
    }
}

#[inline]
fn sigmoid(x: f32) -> f32 {
    1.0 / (1.0 + (-x).exp())
}
