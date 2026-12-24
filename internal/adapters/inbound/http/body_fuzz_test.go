package http_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

type fuzzProblem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
}

func fuzzDo(router http.Handler, method, target string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, bytes.NewReader(body))
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	return rr
}

// fuzzCheckAnswer: whatever the body, the answer is a success or a 4xx problem+json whose status field matches the HTTP
// status. A 5xx would mean a client value reached a failing dependency (the in-memory stores never fail).
func fuzzCheckAnswer(t *testing.T, what string, rr *httptest.ResponseRecorder) {
	t.Helper()
	switch {
	case rr.Code >= 200 && rr.Code < 300:
		return
	case rr.Code >= 400 && rr.Code < 500:
		var p fuzzProblem
		if err := json.Unmarshal(rr.Body.Bytes(), &p); err != nil || p.Status != rr.Code || p.Type == "" || p.Title == "" {
			t.Fatalf("%s: %d answered a malformed problem %q (%v)", what, rr.Code, rr.Body.String(), err)
		}
		if ct := rr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
			t.Fatalf("%s: %d content type %q, want application/problem+json", what, rr.Code, ct)
		}
	default:
		t.Fatalf("%s: status %d with body %q", what, rr.Code, rr.Body.String())
	}
}

// FuzzWriteRequestBodies sends ANY body to the four write endpoints (define path, revise path, define CPT schedule,
// define process flow) over the real router and use cases with local in-memory fakes. The service never panics and
// never answers 5xx; every refusal is a well-formed 4xx problem.
func FuzzWriteRequestBodies(f *testing.F) {
	valid := `{"pathId":"PICK","matchPrefix":"pick","direct":true,"requiredCapabilities":["pick"],"cycleTimeP95":"2h"}`
	for _, s := range []string{
		``, `{}`, `null`, `[]`, valid, `{}}`, valid + ` {}`,
		`{"pathId":"PICK","matchPrefix":"PICK","requiredCapabilities":["pick",null],"cycleTimeP95":"2h"}`,
		`{"pathId":"a/b","matchPrefix":"x","requiredCapabilities":["x"],"cycleTimeP95":"-1h"}`,
		`{"matchPrefix":"pick","requiredCapabilities":["pick"],"cycleTimeP95":"1h","intake":["CUSTOMER_ORDER","CUSTOMER_ORDER"]}`,
		`{"timezone":"UTC","cutoffs":[{"cptId":"c","localTime":"15:00","daysOfWeek":["Mon"],"shipMethod":"g","eligiblePathIds":["PICK"]}]}`,
		`{"timezone":"Mars/Base","cutoffs":[]}`,
		`{"name":"n","stages":[{"pathId":"PICK","processType":"PICK"}]}`,
		`{"name":"n","stages":[{"pathId":"PICK","processType":"NOPE"},null]}`,
	} {
		for which := uint8(0); which < 4; which++ {
			f.Add(which, []byte(s))
		}
	}
	f.Fuzz(func(t *testing.T, which uint8, body []byte) {
		router := newTestServer(t)
		// a stored path for the endpoints that need one to exist
		if rr := fuzzDo(router, http.MethodPost, "/process-paths", []byte(`{"pathId":"PICK","matchPrefix":"pick","direct":true,"requiredCapabilities":["pick"],"cycleTimeP95":"2h"}`)); rr.Code != http.StatusCreated {
			t.Fatalf("seed: %d %s", rr.Code, rr.Body.String())
		}
		targets := []struct{ method, path string }{
			{http.MethodPost, "/process-paths"},
			{http.MethodPut, "/process-paths/PICK"},
			{http.MethodPut, "/sites/sp1/cpt-schedule"},
			{http.MethodPut, "/process-flows/f1"},
		}
		tg := targets[int(which)%len(targets)]
		fuzzCheckAnswer(t, tg.method+" "+tg.path+" "+string(body), fuzzDo(router, tg.method, tg.path, body))
	})
}

// FuzzPathIdentifierInURL: ANY id in the URL of the read and delete endpoints never panics and never answers 5xx; an id
// that was never defined is a 404 (or a routing refusal), never a stored path.
func FuzzPathIdentifierInURL(f *testing.F) {
	for _, s := range []string{"PICK", "", " ", "a/b", "a%2Fb", "%00", "..", "PICK?x=1", "\xff\xfe", "REBIN"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, id string) {
		router := newTestServer(t)
		fuzzDo(router, http.MethodPost, "/process-paths", []byte(`{"pathId":"PICK","matchPrefix":"pick","direct":true,"requiredCapabilities":["pick"],"cycleTimeP95":"2h"}`))
		target := "/process-paths/" + url.PathEscape(id)
		if u, err := url.ParseRequestURI(target); err != nil || u.Path == "" {
			t.Skip()
		}
		for _, method := range []string{http.MethodGet, http.MethodDelete} {
			rr := fuzzDo(router, method, target, nil)
			if rr.Code >= 500 {
				t.Fatalf("%s %s: status %d body %q", method, target, rr.Code, rr.Body.String())
			}
			if method == http.MethodGet && rr.Code == http.StatusOK && id != "PICK" {
				t.Fatalf("GET %s answered a path for an id that was never defined: %s", target, rr.Body.String())
			}
		}
	})
}
