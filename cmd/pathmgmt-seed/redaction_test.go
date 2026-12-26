package main

import (
	"strings"
	"testing"
)

func TestSnippetNeverQuotesTheUpstreamBody(t *testing.T) {
	for _, body := range []string{`{"type":"/problems/x?q=s3cret","detail":"s3cret"}`, `s3cret`, `{"detail":"s3cret"}`} {
		if got := snippet([]byte(body)); strings.Contains(got, "s3cret") {
			t.Fatalf("snippet(%s) = %q", body, got)
		}
	}
}
