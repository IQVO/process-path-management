# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzSkillArgs` | `internal/adapters/inbound/a2a` | FuzzSkillArgs: ANY argument bytes for the four read skills never panic and always get an answer: a stored record (only when the arguments name it) or a 400/404 problem. A 500 would mean a client-controlled value reached a failing  |
| `FuzzParseSkillRequestShapes` | `internal/adapters/inbound/a2a` | FuzzParseSkillRequestShapes: any skill request document either names a skill and is answered (data or a problem), or is a 400 malformed-request: it never panics and never answers an empty skill. |
| `FuzzToolArguments` | `internal/adapters/inbound/mcp` | FuzzToolArguments sends ANY JSON as the arguments of every read tool over the MCP wire. The server never panics or hangs; a call is either rejected (protocol error or tool-level error with text) or, for a get tool, answers only th |
| `FuzzWriteRequestBodies` | `internal/adapters/inbound/http` | FuzzWriteRequestBodies sends ANY body to the four write endpoints (define path, revise path, define CPT schedule, define process flow) over the real router and use cases with local in-memory fakes. The service never panics and nev |
| `FuzzPathIdentifierInURL` | `internal/adapters/inbound/http` | FuzzPathIdentifierInURL: ANY id in the URL of the read and delete endpoints never panics and never answers 5xx; an id that was never defined is a 404 (or a routing refusal), never a stored path. |
| `FuzzContainsNULAgreesWithJSONStrings` | `internal/adapters/inbound/http` | FuzzContainsNULAgreesWithJSONStrings: containsNUL never panics on any bytes, and for a JSON string it agrees with the string itself (raw NUL byte or the \u0000 escape found; an escaped backslash followed by "u0000" is not a NUL). |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | FuzzDecodeCursor: any string is either rejected with ErrInvalidCursor or decodes to a position with a non-empty id that re-encodes to a cursor decoding to the same position. |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | FuzzLimitAndCursorQuery: any raw query string never panics the query readers, and Limit only ever returns a value inside 1..MaxLimit. |
| `FuzzConsumersAnalyticsEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersAnalyticsEventData wraps ANY data payload in a valid CloudEvents 1.0 envelope. With never-failing fakes the consumer never panics and always answers nil (the payload is not read: only id, type and time are). A project |
| `FuzzConsumersAnalyticsRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersAnalyticsRawMessage: any bytes on the topic never panic the consumer. The only error it may answer is the classified poison one (ErrNotCloudEvent: the run loop dead-letters it); a rejected message touches nothing. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters are valid; an empty key, one longer than 128, or any key holding a control, DEL or non-ASCII character is not. |
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | TestCursorRoundTripProp: Decode(Encode(p)) == p for every position with a non-empty id. |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | TestPagesConcatenateToTheFullListProp: walking a keyset-ordered collection page by page returns every row once, in order, never more than `limit` per page, and ends on a page without a cursor. |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | TestLimitProp: Limit accepts exactly the integers 1..MaxLimit and rejects everything else. |
| `TestCatalogueFollowsItsModel` | `internal/application/usecases` | TestCatalogueFollowsItsModel runs random sequences of path, flow and schedule commands through the real use cases and checks every outcome and published event against an oracle, plus the cross-aggregate rule that nothing live ever |
| `TestListPathsWalksEveryPageOnce` | `internal/application/usecases` | TestListPathsWalksEveryPageOnce: Execute returns every stored path exactly once, in id order, for catalogues that span none, one, two or three internal pages and for both the active-only and the full view. |
| `TestListProcessFlowsWalksEveryPageOnce` | `internal/application/usecases` | TestListProcessFlowsWalksEveryPageOnce is the same property for flows. |
| `TestProcessFlowFollowsItsModel` | `internal/domain/processflow` | TestProcessFlowFollowsItsModel runs random Revise / Retire sequences against the oracle above. |
| `TestValidateDefinitionAgreesWithDefine` | `internal/domain/processflow` | TestValidateDefinitionAgreesWithDefine: the standalone validator and Define accept and refuse exactly the same definitions with the same error. |
| `TestParseIntakeAcceptsExactlyDistinctKnownSources` | `internal/domain/shared` | TestParseIntakeAcceptsExactlyDistinctKnownSources: a list parses iff every entry is a known demand source and no entry repeats; the result is the same set in canonical (sorted) order whatever the input order. |
| `TestIntakeRoundTripsAndIsOrderInsensitive` | `internal/domain/shared` | TestIntakeRoundTripsAndIsOrderInsensitive: Strings() is a valid input of ParseIntake that gives an equal intake, and any permutation of the same distinct sources gives an equal intake. |
| `TestIntakeValuesAreIsolatedFromTheirViews` | `internal/domain/shared` | TestIntakeValuesAreIsolatedFromTheirViews: mutating a slice returned by Sources/Strings never changes the intake. |
| `TestParseDestinationLocationRoleAcceptsOnlyTheKnownRoles` | `internal/domain/shared` | TestParseDestinationLocationRoleAcceptsOnlyTheKnownRoles: Parse(String(x)) == x for the four values and every other string is rejected, so a persisted role is always one of the documented ones. |
| `TestEligibilityEqualIsAnEquivalenceAndCopiesItsInput` | `internal/domain/shared` | TestEligibilityEqualIsAnEquivalenceAndCopiesItsInput: an eligibility equals a copy built from its own accessors, is equal to itself, and is unaffected by later changes to the slices and pointer it was built from. |
| `TestProcessPathFollowsItsModel` | `internal/domain/processpath` | TestProcessPathFollowsItsModel runs random Revise / Deactivate sequences (valid, invalid, no-op and post-deactivation revisions) against the oracle above. |
| `TestDefineRejectsExactlyTheBrokenRules` | `internal/domain/processpath` | TestDefineRejectsExactlyTheBrokenRules: Define accepts a definition iff every rule holds, reports the first broken one in the documented order (id, prefix, capabilities, role, cycle time) and starts Active at version 1. |
| `TestNewCutoffLocalTimeIsExactlyHHMM` | `internal/domain/cptschedule` | TestNewCutoffLocalTimeIsExactlyHHMM: the 24-hour HH:MM form is accepted for every valid time and for nothing else, whatever the other (valid) fields are. |
| `TestNewCutoffReportsTheFirstBrokenRule` | `internal/domain/cptschedule` | TestNewCutoffReportsTheFirstBrokenRule: the checks run in the documented order and a cutoff is accepted iff all hold; an accepted cutoff does not alias the caller's slices. |
| `TestCPTScheduleFollowsItsModel` | `internal/domain/cptschedule` | TestCPTScheduleFollowsItsModel runs random Revise sequences (valid, invalid, duplicate cptIds, no-op) against the oracle above. |

## Not covered, and why

- Postgres repositories, the outbox relay and the analytics store: integration tests (testcontainers) cover them; the property tests use the in-memory fakes only (no sibling REST/MCP calls anywhere).
- The Kafka consumer's `Run`/`handleFetchedMessage` loop (retry, DLQ publish, commit) needs a live `kafka.Reader`; the fuzz targets drive `HandleMessage`, which is the decode, dispatch and claim+apply step.
- Idempotency middleware replay classes: integration tests; only the key validator and NUL detector are fuzzed.

## Findings

- The A2A `decodeStrict` accepted a document with a stray closing bracket (`{}}`) because `dec.More()` is false before `}`/`]`; the second token must now be EOF. Pinned by `FuzzDecodeStrictAcceptsOnlyOneJSONValue`.

## Observations (behaviour left unchanged, for the owner)

- REST `decodeJSON` (`internal/adapters/inbound/http/server.go`) reads one JSON value with `json.NewDecoder(r.Body).Decode` and does neither `DisallowUnknownFields` nor an EOF check, so `POST /process-paths` with `{...}}garbage` or an unknown field answers 201. The A2A decoder is strict, the REST one is lenient; tightening REST is a contract change, so it was not touched here. The write-body fuzz target only requires a success or a well-formed 4xx problem, never a 5xx.
- The analytics consumer's `HandleMessage` returns an error wrapping `cloudevents.ErrNotCloudEvent` for anything that is not a valid CloudEvents 1.0 event (a whitespace-only `id` included: the SDK validator trims it); `handleFetchedMessage` dead-letters those. The raw-message fuzz target allows exactly that error and nothing else; the valid-envelope target allows it only for a blank `id`. Seed: `testdata/fuzz/FuzzConsumersAnalyticsEventData/beeeb91de06372dd`.
- The cloudevents sdk-go decoder (jsoniter) refuses a whole event whose `data` holds a JSON number beyond float64 (`1e1000`, `-1e309`, `[1e1000]`, `{"a":1e999}`), with `readNumberAsString: invalid number`, so `HandleMessage` answers `ErrNotCloudEvent` and `handleFetchedMessage` dead-letters it, even though this consumer never reads the payload. RFC 8259 grammar allows such a number and section 6 lets an implementation limit the range, so this is the documented "not a valid CloudEvent: poison" outcome, not a retry. The nightly `FuzzConsumersAnalyticsEventData` crash (id `"0"`, data `1e1000`, seed `testdata/fuzz/FuzzConsumersAnalyticsEventData/4ff855d76b35f002`) was the oracle: it now also allows `ErrNotCloudEvent` exactly when the data holds a float64-overflowing number (`overflowsFloat64`) and the projection was not reached; every other valid envelope must still answer nil. The refusal is order-dependent in the SDK (the same number was accepted in a probe where `datacontenttype` preceded `data`, and a 330-digit integer without exponent is accepted); this context's own producer never emits such numbers. Whether `Decode` should tolerate an out-of-range number in a payload it does not read (apply instead of dead-letter) is a contract decision for the owner; behaviour unchanged here.
- `ProcessPath.Revise`/`Deactivate` never change `version` (the Postgres repo owns it) while `ProcessFlow.Revise`/`Retire` bump it in the domain. The model tests assert each as implemented.
