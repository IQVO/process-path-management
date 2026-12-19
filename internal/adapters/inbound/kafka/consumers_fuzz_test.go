package kafka_test

import (
	"encoding/json"
	"errors"
	"log/slog"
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
// consumer never panics and always answers nil (the payload is not read: only id, type and time are), with one
// documented poison exception, exactly ErrNotCloudEvent (the run loop dead-letters it, never retries): a blank id. A
// number beyond float64 inside data is NOT an exception any more: Decode delivers it (harness-template decision 0003). A projecting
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

// documentedPoison reports whether err is the one documented classified-poison rejection of a well-formed envelope:
// a blank id (id MUST be non-empty).
func documentedPoison(id string, _ []byte, err error) bool {
	return errors.Is(err, cloudevents.ErrNotCloudEvent) && strings.TrimSpace(id) == ""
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
