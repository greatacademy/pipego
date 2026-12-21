package main

import "testing"

func TestVisionMultimodalExample(t *testing.T) {
	lctx := buildVisionContext("Describe this", []byte{1, 2, 3})
	msgs := lctx.Messages()
	if len(msgs) != 2 || len(msgs[1].Parts) != 2 || msgs[1].Parts[1].Type != "image_base64" {
		t.Fatalf("unexpected multimodal messages: %+v", msgs)
	}
}
