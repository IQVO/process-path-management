package catalogue

import (
	"encoding/json"
	"os"
	"testing"
)

// The embedded bytes ARE the committed file: a stale or hand-edited copy
// inside the binary is the failure this guards against.
func TestPathsAreTheCommittedFile(t *testing.T) {
	onDisk, err := os.ReadFile("paths.json")
	if err != nil {
		t.Fatalf("reading catalogue/paths.json: %v", err)
	}
	if string(Paths()) != string(onDisk) {
		t.Fatalf("the embedded catalogue differs from paths.json on disk")
	}
}

func TestPathsParseToTheDeclaredEntries(t *testing.T) {
	var doc struct {
		Paths []map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(Paths(), &doc); err != nil {
		t.Fatalf("embedded catalogue is not JSON: %v", err)
	}
	if len(doc.Paths) == 0 {
		t.Fatal("the embedded catalogue declares no paths")
	}
	ids := map[string]bool{}
	for _, p := range doc.Paths {
		var id string
		if err := json.Unmarshal(p["pathId"], &id); err != nil || id == "" {
			t.Fatalf("entry without a pathId: %v", p)
		}
		if ids[id] {
			t.Fatalf("pathId %s declared twice", id)
		}
		ids[id] = true
	}
	for _, want := range []string{"PICK", "REPLENISH", "DISPATCH"} {
		if !ids[want] {
			t.Fatalf("the embedded catalogue does not declare %s", want)
		}
	}
}
