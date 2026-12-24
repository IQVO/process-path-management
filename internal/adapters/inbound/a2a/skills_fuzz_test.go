package a2a

import (
	"encoding/json"
	"testing"
)

// FuzzSkillArgs: ANY argument bytes for the two catalogue skills never panic and always get an answer: a stored record
// (only when the arguments name it) or a 400/404 problem. A 500 would mean a client-controlled value reached a failing
// dependency (the in-memory stores never fail).
func FuzzSkillArgs(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"pathId":"PICK"}`, `{"flowId":"single-unit"}`, `{"flowId":"single-unit","activeOnly":true}`, `{"pathId":"PICK","activeOnly":false}`, `{"pathId":null}`, `{"pathId":" "}`, `{"flowId":"ghost"}`, `{"pathId":"ghost"}`, `{"flowId":"old"}`, `{"pathId":"REBIN"}`, `{"activeOnly":false}`, `{"activeOnly":null}`, `{"activeOnly":"yes"}`, `{"pathId":"a\u0000b"}`, `{"pathId":1}`, `{"x":1}`, `{}}`, `[]`, `null`, ` `} {
		for which := uint8(0); which < 3; which++ {
			f.Add(which, []byte(s))
		}
	}
	f.Fuzz(func(t *testing.T, which uint8, args []byte) {
		deps := flowDeps(t)
		skill := []string{skillProcessPathCatalogue, skillProcessFlowCatalogue, "nope"}[int(which)%3]
		dto, prob := run(t.Context(), deps, skillRequest{Skill: skill, Arguments: json.RawMessage(args)})
		if prob != nil {
			if prob.Status != 400 && prob.Status != 404 {
				t.Fatalf("skill %s with %q: problem %+v, want 400 or 404", skill, args, prob)
			}
			return
		}
		if dto.ProcessPath == nil && dto.ProcessPaths == nil && dto.ProcessFlow == nil && dto.ProcessFlows == nil || dto.summary == "" {
			t.Fatalf("skill %s with %q answered an empty result %+v", skill, args, dto)
		}
		if skill == "nope" {
			t.Fatalf("an unknown skill was answered: %+v", dto)
		}
	})
}

// FuzzParseSkillRequestShapes: any skill request document either names a skill and is answered (data or a problem), or
// is a 400 malformed-request: it never panics and never answers an empty skill.
func FuzzParseSkillRequestShapes(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"skill":"process_path_catalogue","arguments":{"pathId":"PICK"}}`, `{"skill":""}`, `{"skill":1}`, `{"skill":"x","extra":1}`, `{"skill":"process_path_catalogue"} {}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var req skillRequest
		if err := decodeStrict(raw, &req); err != nil {
			return
		}
		if req.Skill == "" {
			return // parseSkillRequest turns this into a 400
		}
		_, prob := run(t.Context(), flowDeps(t), req)
		if prob != nil && prob.Status != 400 && prob.Status != 404 {
			t.Fatalf("request %q: problem %+v, want 400 or 404", raw, prob)
		}
	})
}
