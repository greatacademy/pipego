//! Streaming sentence segmentation, Markdown stripping, and expressive tag parsing.

mod abi;

use serde::Serialize;

const ABBREVIATIONS: &[&str] = &[
    "mr.", "mrs.", "ms.", "dr.", "prof.", "sr.", "jr.", "vs.", "etc.", "e.g.", "i.e.", "st.",
];

/// A parsed segment from expressive LLM output (either spoken text or an expression tag).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExpressiveSegment {
    pub kind: String, // "text" or "tag"
    pub value: String,
}

/// Incremental sentence aggregator for low-latency LLM -> TTS streaming.
#[derive(Default)]
pub struct SentenceSegmenter {
    buf: String,
}

impl SentenceSegmenter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds a streamed token chunk and returns any newly completed sentences.
    pub fn push(&mut self, chunk: &str) -> Vec<String> {
        self.buf.push_str(chunk);
        let mut out = Vec::new();

        while let Some(split_at) = find_sentence_boundary(&self.buf) {
            let sentence = self.buf[..split_at].trim().to_string();
            self.buf.drain(..split_at);
            if !sentence.is_empty() {
                out.push(sentence);
            }
        }
        out
    }

    /// Flushes any remaining buffered text as a final sentence.
    pub fn flush(&mut self) -> Option<String> {
        let s = self.buf.trim().to_string();
        self.buf.clear();
        if s.is_empty() { None } else { Some(s) }
    }
}

fn find_sentence_boundary(s: &str) -> Option<usize> {
    let chars: Vec<(usize, char)> = s.char_indices().collect();
    for i in 0..chars.len() {
        let (byte_idx, ch) = chars[i];
        let is_cjk_end = matches!(ch, '。' | '！' | '？');
        let is_ascii_end = matches!(ch, '.' | '!' | '?');

        if is_cjk_end {
            return Some(byte_idx + ch.len_utf8());
        }
        if is_ascii_end {
            // Require trailing whitespace or newline after ASCII sentence-enders so
            // decimals (3.14), URLs, and streaming tokens don't split prematurely.
            let next = chars.get(i + 1).map(|(_, c)| *c);
            if !matches!(next, Some(c) if c.is_whitespace()) {
                continue;
            }
            if ch == '.' {
                // Check abbreviation before this dot.
                let prefix = &s[..byte_idx + 1];
                let last_word = prefix
                    .split_whitespace()
                    .next_back()
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if ABBREVIATIONS.contains(&last_word.as_str()) {
                    continue;
                }
            }
            return Some(byte_idx + 1);
        }
    }
    None
}

/// Strips common Markdown formatting (`**`, `*`, `` ` ``, `# `, `[label](url)`) for clean TTS input.
pub fn strip_markdown(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // Strip markdown links: [label](url) -> label
        if bytes[i] == b'['
            && let Some(close_bracket) = input[i + 1..].find(']')
        {
            let after_bracket = i + 1 + close_bracket + 1;
            if after_bracket < bytes.len()
                && bytes[after_bracket] == b'('
                && let Some(close_paren) = input[after_bracket + 1..].find(')')
            {
                out.push_str(&input[i + 1..i + 1 + close_bracket]);
                i = after_bracket + 1 + close_paren + 1;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        if matches!(ch, '*' | '`' | '~') {
            i += ch.len_utf8();
            continue;
        }
        out.push(ch);
        i += ch.len_utf8();
    }
    // Strip leading heading hashes per line.
    out.lines()
        .map(|l| l.trim_start_matches('#').trim_start())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Parses inline expressive tags such as `[laugh]` or `[sigh]` into ordered segments.
pub fn parse_expressive_tags(input: &str) -> Vec<ExpressiveSegment> {
    let mut segments = Vec::new();
    let mut rest = input;
    while let Some(open) = rest.find('[') {
        if open > 0 {
            let txt = rest[..open].trim();
            if !txt.is_empty() {
                segments.push(ExpressiveSegment {
                    kind: "text".to_string(),
                    value: txt.to_string(),
                });
            }
        }
        let after_open = &rest[open + 1..];
        if let Some(close) = after_open.find(']') {
            let tag = after_open[..close].trim();
            if !tag.is_empty() {
                segments.push(ExpressiveSegment {
                    kind: "tag".to_string(),
                    value: tag.to_string(),
                });
            }
            rest = &after_open[close + 1..];
        } else {
            let txt = rest[open..].trim();
            if !txt.is_empty() {
                segments.push(ExpressiveSegment {
                    kind: "text".to_string(),
                    value: txt.to_string(),
                });
            }
            return segments;
        }
    }
    let tail = rest.trim();
    if !tail.is_empty() {
        segments.push(ExpressiveSegment {
            kind: "text".to_string(),
            value: tail.to_string(),
        });
    }
    segments
}
