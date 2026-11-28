// Package catalogue exposes the DECLARED process-path catalogue
// (catalogue/paths.json, ADR 0033) to Go binaries at build time.
//
// paths.json is the reviewed record of the paths every environment must
// define. The final image ships only binaries, so cmd/pathmgmt-seed embeds the
// file through this package (ADR 0044): go:embed cannot reference files above
// the package directory, hence a package next to the file. scripts/
// seed_catalogue.py keeps reading the file from disk; both read the same bytes.
package catalogue

import _ "embed"

// File is the repository path of the declared catalogue, relative to the
// module root.
const File = "catalogue/paths.json"

// pathsJSON holds catalogue/paths.json exactly as committed.
//
//go:embed paths.json
var pathsJSON string

// Paths returns the declared catalogue as committed (a JSON document whose
// "paths" array holds one POST /process-paths body per entry).
func Paths() []byte {
	return []byte(pathsJSON)
}
