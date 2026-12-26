package kafka

import (
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
)

// The dead-letter error header must not quote the message it refused.
func TestDLQHeaders_DoNotQuoteTheRefusedMessage(t *testing.T) {
	for _, value := range []string{
		`{"specversion":"1.0","id":"1","source":"/s","type":"t","time":"s3cr3t"}`,
		`{"specversion":"s3cr3t","id":"1","source":"/s","type":"t"}`,
		`{"specversion":"1.0","id":"1","source":"/s","type":"t","subject":{"a":"s3cr3t"}}`,
		`{"specversion":"1.0","id":"1","source":"::s3cr3t","type":"t"}`,
	} {
		_, err := decodeAnalyticsEvent([]byte(value))
		if err == nil {
			t.Fatalf("%s: want a decode error", value)
		}
		for _, h := range dlqHeaders(kafkago.Message{}, "t", err) {
			if strings.Contains(string(h.Value), "s3cr3t") {
				t.Errorf("%s quotes the message: %s", h.Key, h.Value)
			}
		}
	}
}
