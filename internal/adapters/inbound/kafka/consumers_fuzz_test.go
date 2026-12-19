package kafka_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	inboundkafka "github.com/claudioed/process-path-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/process-path-management/internal/adapters/kafka/cloudevents"
)

var fuzzedAnalyticsTypes = []struct{ eventType, method string }{
	{cloudevents.TypeProcessPathCreated, "created"},
	{cloudevents.TypeProcessPathUpdated, "updated"},
	{cloudevents.TypeProcessPathDeactivated, "deactivated"},
	{cloudevents.TypeCPTScheduleChanged, ""},
	{cloudevents.TypeProcessFlowDefined, ""},
	{"com.warehouse.wes.other.processpath.ProcessPathCreated", ""},
}

func newFuzzConsumer() (*inboundkafka.AnalyticsConsumer, *fakeProjection) {
	proj := &fakeProjection{}
	return &inboundkafka.AnalyticsConsumer{Projection: proj, Processed: newFakeProcessed(), Logger: slog.New(slog.DiscardHandler)}, proj
}

// FuzzConsumersAnalyticsEventData wraps ANY data payload in a valid CloudEvents 1.0 envelope. With never-failing fakes the
// consumer never panics and always answers nil (the payload is not read: only id, type and time are), with two
// documented poison exceptions, both exactly ErrNotCloudEvent (the run loop dead-letters it, never retries): a blank id,
// and a data number that overflows float64 (see dataOverflowsFloat64). A projecting
// type reaches exactly the matching projection method once with the envelope id, any other type reaches none, and a
// redelivery of the same event is a no-op.
func FuzzConsumersAnalyticsEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"path_id":"PICK"}`))
	f.Add(uint8(1), "ev-2", []byte(`[1]`))
	f.Add(uint8(2), "ev-3", []byte(`null`))
	f.Add(uint8(3), "ev-4", []byte(`"text"`))
	f.Add(uint8(0), "a\x00b", []byte(`{"a":`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		if !utf8.ValidString(id) {
			t.Skip() // JSON cannot carry it byte for byte
		}
		spec := fuzzedAnalyticsTypes[int(typeIdx)%len(fuzzedAnalyticsTypes)]
		raw, ok := fuzzEnvelope(spec.eventType, id, data)
		if !ok {
			t.Skip()
		}
		c, proj := newFuzzConsumer()
		if err := c.HandleMessage(t.Context(), raw); err != nil {
			if documentedPoison(id, data, err) {
				return
			}
			t.Fatalf("HandleMessage returned %v for %s id %q data %q", err, spec.eventType, id, data)
		}
		wantCalls := 0
		if spec.method != "" {
			wantCalls = 1
		}
		if len(proj.calls) != wantCalls || (wantCalls == 1 && (proj.calls[0].method != spec.method || proj.calls[0].eventId != id)) {
			t.Fatalf("type %s id %q: projection calls %+v, want %d x %q", spec.eventType, id, proj.calls, wantCalls, spec.method)
		}
		if err := c.HandleMessage(t.Context(), raw); err != nil || len(proj.calls) != wantCalls {
			t.Fatalf("redelivery: err %v, %d calls, want a no-op (%d calls)", err, len(proj.calls), wantCalls)
		}
	})
}

// documentedPoison reports whether err is one of the two documented classified-poison rejections of a well-formed
// envelope: a blank id (id MUST be non-empty) or a data number the SDK cannot read (PBT.md Observations).
func documentedPoison(id string, data []byte, err error) bool {
	if !errors.Is(err, cloudevents.ErrNotCloudEvent) {
		return false
	}
	return strings.TrimSpace(id) == "" || dataOverflowsFloat64(data)
}

// dataOverflowsFloat64 reports whether data (valid JSON) holds a number that does not fit a float64 (e.g. 1e700). The
// CloudEvents SDK decodes `data` as a generic value when it appears before `datacontenttype` in the envelope (the
// order json.Marshal gives a map), and its jsoniter reader then fails the whole envelope on such a number. Narrow on
// purpose: only this input shape may be rejected, and only as the classified poison error.
func dataOverflowsFloat64(data []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	for {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		if n, ok := tok.(json.Number); ok {
			if f, perr := strconv.ParseFloat(n.String(), 64); perr != nil && math.IsInf(f, 0) {
				return true
			}
		}
	}
}

// fuzzEnvelope wraps data (as JSON when valid, else as a string) in a CloudEvents 1.0 structured-mode envelope.
func fuzzEnvelope(eventType, id string, data []byte) ([]byte, bool) {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": eventType, "subject": "PICK",
		"time": "2026-10-25T10:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	raw, err := json.Marshal(env)
	return raw, err == nil
}

// FuzzConsumersAnalyticsRawMessage: any bytes on the topic never panic the consumer. The only error it may answer is
// the classified poison one (ErrNotCloudEvent: the run loop dead-letters it); a rejected message touches nothing.
func FuzzConsumersAnalyticsRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"specversion":"1.0","id":"x","source":"/s","type":"` + cloudevents.TypeProcessPathCreated + `"}`))
	f.Add([]byte(`{"event_id":"e","event_type":"ProcessPathCreated","occurred_at":"2026-01-01T00:00:00Z"}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		c, proj := newFuzzConsumer()
		err := c.HandleMessage(t.Context(), raw)
		if err != nil && !errors.Is(err, cloudevents.ErrNotCloudEvent) {
			t.Fatalf("HandleMessage returned %v for raw %q, want nil or ErrNotCloudEvent", err, raw)
		}
		if err != nil && len(proj.calls) != 0 {
			t.Fatalf("a rejected message reached the projection: %+v", proj.calls)
		}
	})
}
