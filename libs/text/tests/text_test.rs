use pipego_text::{ExpressiveSegment, SentenceSegmenter, parse_expressive_tags, strip_markdown};

// source: tests/test_english_sentence_aggregation.py
#[test]
fn streaming_sentence_segmentation_handles_abbreviations_and_cjk() {
    let mut seg = SentenceSegmenter::new();
    assert!(seg.push("Hello Dr. Smith. ").eq(&vec!["Hello Dr. Smith."]));
    assert!(seg.push("The value is 3.14").is_empty());
    assert!(
        seg.push(" today! Next")
            .eq(&vec!["The value is 3.14 today!"])
    );
    assert!(
        seg.push(" sentence。你好！")
            .eq(&vec!["Next sentence。", "你好！"])
    );
    assert_eq!(seg.flush(), None);
}

#[test]
fn markdown_stripping() {
    let cleaned = strip_markdown("# Title\nHello **world** see [PipeGo](https://example.com)!");
    assert_eq!(cleaned, "Title\nHello world see PipeGo!");
}

// source: tests/test_tagged_llm_text_parser.py
#[test]
fn expressive_tag_parsing() {
    let segs = parse_expressive_tags("Oh [laugh] that is great [sigh]");
    assert_eq!(
        segs,
        vec![
            ExpressiveSegment {
                kind: "text".into(),
                value: "Oh".into()
            },
            ExpressiveSegment {
                kind: "tag".into(),
                value: "laugh".into()
            },
            ExpressiveSegment {
                kind: "text".into(),
                value: "that is great".into()
            },
            ExpressiveSegment {
                kind: "tag".into(),
                value: "sigh".into()
            },
        ]
    );
}
