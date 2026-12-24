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
| `TestCatalogueServiceModelProp` (+ `...Coverage`) | `internal/application/usecases` | The application model: random sequences of the six write use cases plus a `retry` of the previous command over the in-memory adapters; every answer, every store and every CloudEvent on the wire (real `kafka.Encode` + `cloudevents.Decode`: type, subject, time, payload, count, unique id) match the model, and nothing live refers to a missing or deactivated path. |
| `TestListPathsWalksEveryPageOnceProp` | `internal/application/usecases` | Execute returns every stored path exactly once, in id order, for catalogues that span none, one, two or three internal pages and for both the active-only and the full view. |
| `TestListProcessFlowsWalksEveryPageOnceProp` | `internal/application/usecases` | The same property for flows. |
| `TestProcessFlowModelProp` (+ `...Coverage`) | `internal/domain/processflow` | Model-based: Revise / Retire (same, renamed, retyped, added, dropped, reordered, fresh, one rule broken, after retirement) against the model: returns, errors, version, every event builder, reader copies, Rehydrate(getters). |
| `TestValidateDefinitionAgreesWithDefineProp` | `internal/domain/processflow` | The standalone validator and Define accept and refuse exactly the same definitions with the same error. |
| `TestParseIntakeAcceptsExactlyDistinctKnownSourcesProp` | `internal/domain/shared` | A list parses iff every entry is a known demand source and no entry repeats; the result is the same set in canonical (sorted) order whatever the input order. |
| `TestIntakeRoundTripsAndIsOrderInsensitiveProp` | `internal/domain/shared` | Strings() is a valid input of ParseIntake that gives an equal intake, and any permutation of the same distinct sources gives an equal intake. |
| `TestIntakeValuesAreIsolatedFromTheirViewsProp` | `internal/domain/shared` | Mutating a slice returned by Sources/Strings never changes the intake. |
| `TestParseDestinationLocationRoleAcceptsOnlyTheKnownRolesProp` | `internal/domain/shared` | Parse(String(x)) == x for the four values and every other string is rejected. |
| `TestEligibilityEqualIsAnEquivalenceAndCopiesItsInputProp` | `internal/domain/shared` | An eligibility equals a copy built from its own accessors, is equal to itself, and is unaffected by later changes to the slices and pointer it was built from. |
| `TestProcessPathModelProp` (+ `...Coverage`) | `internal/domain/processpath` | Model-based: Revise / Deactivate (no-op, one field changed, fresh, one rule broken, after deactivation) against the model: returns, errors, every getter, reader copies, Rehydrate(getters), construction rules. |
| `TestDefineRejectsExactlyTheBrokenRulesProp` | `internal/domain/processpath` | Define accepts a definition iff every rule holds, reports the first broken one in the documented order (id, prefix, capabilities, role, cycle time) and starts Active at version 1. |
| `TestNewCutoffLocalTimeIsExactlyHHMMProp` | `internal/domain/cptschedule` | The 24-hour HH:MM form is accepted for every valid time and for nothing else. |
| `TestNewCutoffReportsTheFirstBrokenRuleProp` | `internal/domain/cptschedule` | The checks run in the documented order and a cutoff is accepted iff all hold; an accepted cutoff does not alias the caller's slices. |
| `TestCPTScheduleModelProp` (+ `...Coverage`) | `internal/domain/cptschedule` | Model-based: Revise (same, one field of one cutoff changed, cutoffs added/dropped/moved, new zone, fresh, one rule broken) against the model: returns, errors, the CPTScheduleChanged payload, AllEligiblePathIds, reader copies, Rehydrate(getters). |

## Model-based coverage

Standard: `.claude/rules/fleet/property-and-fuzz-testing.md` section 2 (wave 2). Classes: A stateful aggregate
(model-based test), B pure policy / value object (stateless properties), C projection (replay), D untrusted-input
decoder (fuzz), E nothing to test.

| Package | Class | Test | What the model checks |
|---|---|---|---|
| `internal/domain/processpath` | A (`Revise`, `Deactivate`) | `TestProcessPathModelProp`, `TestProcessPathModelPropCoverage` | Revise: status first (`ErrPathDeactivated`), then exactly one injected rule (empty prefix, upper case, no capabilities, cycle time 0 / negative, with the 1ns boundary drawn as valid); no-op vs change predicted from the model's own record; every getter as one view; Deactivate idempotent; reader copies (capabilities, eligibility slices and pointer) and the caller's slices after the call cannot reach the path; `Rehydrate(getters)` equals the model. |
| `internal/domain/cptschedule` | A (`Revise`; `NewCutoff`/`Define` build it) | `TestCPTScheduleModelProp`, `TestCPTScheduleModelPropCoverage` | Revise: one injected rule (empty zone, unknown zone, no cutoffs, duplicate cptId) or no-op/change by an ordered list comparison; `ToSnapshot` (the CPTScheduleChanged payload) equals the event built from the model after every step; `AllEligiblePathIds` = the model's sorted distinct union; caller, reader and event copies cannot reach the schedule; `Rehydrate(getters)`. |
| `internal/domain/processflow` | A (`Revise`, `Retire`) | `TestProcessFlowModelProp`, `TestProcessFlowModelPropCoverage` | Revise: retired first (`ErrFlowRetired`), then one injected rule (empty name, no stages, the zero `Stage{}` at any position, duplicate path); version = 1 + accepted changes; `RevisedEvent` / `RetiredEvent` / `DefinedEvent` / `Snapshot` equal the model state; `StagePathIds` in stage order; reader and caller copies; `Rehydrate(getters)`. |
| `internal/domain/shared` | B (value objects: `Intake`, `Eligibility`, `DestinationLocationRole`) | wave-1 `shared_prop_test.go` (renamed with `Prop`) | Round trip, order independence, canonical order, isolation from views, equivalence of `Equal`. Already complete; nothing added. |
| `internal/application/usecases` | application model | `TestCatalogueServiceModelProp`, `TestCatalogueServiceModelPropCoverage` | See the properties table. The wave-1 `TestCatalogueFollowsItsModel` (local fakes, event kinds only) is replaced by it. |

Notes:

- No class C or D package under `internal/domain`: the decoders (REST bodies, path ids, cursor, MCP and A2A
  arguments, the analytics consumer) are already fuzzed (table above), and the projections live in
  `internal/analytics` / the projector, outside this wave's scope.
- Generators draw the NEXT VALID command and inject at most one fault from an enum (the fault names the expected
  refusal), so every refusal kind is drawn often at rapid's default 100 checks; absorbing commands (Deactivate,
  Retire) get one menu key against three revise keys. Each `...Coverage` twin ran `-count=200` with 0 misses; the
  application twin pools three `rapid.Check` runs (about 30 required outcomes) and logs the counts.
- Idempotency at the application layer: the PUT-shaped commands (revise, deactivate, define flow, retire, define
  schedule) are idempotent by method, so the model's `retry` action re-sends the previous command unchanged and
  requires the same answer with no second event. The POST `Idempotency-Key` middleware
  (`internal/adapters/inbound/http/idempotency.go`) is bound to `*pgxpool.Pool` and has no in-memory store, so its
  replay classes stay with the integration tests.
- The application model imports `adapters/outbound/memory` and `adapters/outbound/kafka` (test code only, package
  `usecases_test`), against the comment in `fakes_test.go` that use-case tests use local fakes: the wave-2 standard
  asks for the in-memory adapters and the real encoder so the CloudEvents on the wire are checked. Still local
  only: no sibling context is called.
- Every new property was proved by hand mutation (21 mutants over the three aggregates and five use cases, e.g. a
  dropped `updatedAt`/`version++`, aliasing of the caller's or reader's slice, `stagesEqual` comparing only the
  path, a missing in-active-flow guard, a revise that publishes on a no-op, a Defined event published as Revised):
  all failed and shrank, then were reverted.

Findings of this wave:

- All 15 wave-1 rapid tests in `internal/domain/*` and `internal/application/usecases` had no `Prop` in their
  name, so `make prop` / the `prop-fuzz` CI job (`-run Prop`, 1000 checks) never ran them: 11 renamed (tests
  only), the 4 model tests replaced by the `...ModelProp` tests above.
- No production defect found: every hand mutant was killed and the model agreed with the aggregates and use cases.

## Not covered, and why

- Postgres repositories, the outbox relay and the analytics store: integration tests (testcontainers) cover them; the property tests use the in-memory fakes only (no sibling REST/MCP calls anywhere).
- The Kafka consumer's `Run`/`handleFetchedMessage` loop (retry, DLQ publish, commit) needs a live `kafka.Reader`; the fuzz targets drive `HandleMessage`, which is the decode, dispatch and claim+apply step.
- Idempotency middleware replay classes: integration tests; only the key validator and NUL detector are fuzzed.

## Findings

- The A2A `decodeStrict` accepted a document with a stray closing bracket (`{}}`) because `dec.More()` is false before `}`/`]`; the second token must now be EOF. Pinned by `FuzzDecodeStrictAcceptsOnlyOneJSONValue`.

## Observations (behaviour left unchanged, for the owner)

- REST `decodeJSON` (`internal/adapters/inbound/http/server.go`) reads one JSON value with `json.NewDecoder(r.Body).Decode` and does neither `DisallowUnknownFields` nor an EOF check, so `POST /process-paths` with `{...}}garbage` or an unknown field answers 201. The A2A decoder is strict, the REST one is lenient; tightening REST is a contract change, so it was not touched here. The write-body fuzz target only requires a success or a well-formed 4xx problem, never a 5xx.
- The analytics consumer's `HandleMessage` returns an error wrapping `cloudevents.ErrNotCloudEvent` for anything that is not a valid CloudEvents 1.0 event (a whitespace-only `id` included: the SDK validator trims it); `handleFetchedMessage` dead-letters those. The raw-message fuzz target allows exactly that error and nothing else; the valid-envelope target allows it only for a blank `id`. Seed: `testdata/fuzz/FuzzConsumersAnalyticsEventData/beeeb91de06372dd`.
- Nightly finding (run 50423773312), resolved by harness-template decision 0003: a valid envelope whose `data` holds a number that overflows float64 (`{"data":1e700,...}`) made the CloudEvents SDK fail the whole envelope, so the consumer dead-lettered a valid event. `cloudevents.Decode` now delivers it (`TestDecodeOverflowingNumberIsDelivered`, `TestAnalyticsConsumer_OverflowingDataNumberIsDelivered`, seed `testdata/fuzz/FuzzConsumersAnalyticsEventData/overflow-number-float64`); the fuzz oracle allows `ErrNotCloudEvent` only for a blank `id`.
- Nightly crash (`FuzzConsumersAnalyticsEventData`, id `"0"`, data `1e1000`) was the same SDK float64-overflow refusal. With develop's `cloudevents.Decode` (harness-template decision 0003) the seed passes under the narrow oracle (only a blank `id` may answer `ErrNotCloudEvent`), so no oracle allowance is kept; the crasher stays as a regression seed: `testdata/fuzz/FuzzConsumersAnalyticsEventData/4ff855d76b35f002`.
- `ProcessPath.Revise`/`Deactivate` never change `version` (the Postgres repo owns it) while `ProcessFlow.Revise`/`Retire` bump it in the domain. The model tests assert each as implemented.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
