# Mutation testing

Tool: gremlins v0.6.0, configuration `.gremlins.yaml` (workers 1, timeout-coefficient 30, thresholds efficacy 99 /
mutant-coverage 99, plain numbers so the gate is live). Thresholds are never lowered.

## What runs where

| Job | Target | Packages |
|---|---|---|
| `mutation-fast` (`ci.yml`, every push / PR, blocking, 30 min) | `make mutation-fast` | one `gremlins unleash` per package of the Makefile's `MUTATION_FAST_PKGS`: `./internal/domain/cptschedule`, `./internal/domain/processflow`, `./internal/domain/processpath` (every class-A aggregate, PBT.md "Model-based coverage") and `./internal/domain/shared` |
| `mutation` (`scheduled.yml`, weekly schedule / dispatch) | `make mutation` (same command as the job) | `./internal/domain` as a whole |

Before this change `mutation-fast` ran `gremlins unleash ./internal/domain` once: every package was already mutated,
but only one domain-wide score was gated. Now each package must pass the thresholds on its own, so a weak package
cannot hide behind the others. `MUTATION_FAST_PKGS` is the single list (CI runs the Makefile target); a new domain
package must be added there.

## Per package, before / after the model-based wave

Measured locally on macOS after `go clean -testcache`, private GOCACHE, `gremlins unleash <pkg>` with the repo's
`.gremlins.yaml`; "before" on a copy of origin/develop, "after" on this branch.

| Package | Before (origin/develop) | After (this branch) | Gate 99 / 99 |
|---|---|---|---|
| `internal/domain/cptschedule` | 39 mutants: killed 39 / lived 0 / not covered 0; 100% / 100% | killed 39 / lived 0 / not covered 0; 100% / 100% | pass |
| `internal/domain/processflow` | 16: killed 16 / 0 / 0; 100% / 100% | 16 / 0 / 0; 100% / 100% | pass |
| `internal/domain/processpath` | 16: killed 16 / 0 / 0; 100% / 100% | 16 / 0 / 0; 100% / 100% | pass |
| `internal/domain/shared` | 16: killed 16 / 0 / 0; 100% / 100% | 16 / 0 / 0; 100% / 100% | pass |
| `internal/domain` (whole, weekly) | 87: killed 87 / 0 / 0; 100% / 100% | 87 / 0 / 0; 100% / 100% | pass |

The scores did not move: the example and wave-1 tests already killed every mutant gremlins generates here. The
model tests add what gremlins' operator set does not express (dropped assignments, aliasing, wrong event builder,
a skipped guard in a use case): 21 such hand mutants, all killed (PBT.md "Model-based coverage").

No surviving or equivalent mutants. There is no unbounded loop in the domain, so the jobs carry no `ulimit -v` cap.
