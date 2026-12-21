# CF-06 — Verification evidence

**Original verification · 12 December 2026**  
**Accepted within scope · 21 December 2026** · [Final review](#final-review-and-acceptance)

## Scope and provenance

CF-06 reuses CF-05 projectTrace/compareTraces and the earlier reference realizations. The reviewed finite contract is independent of the native candidates. The pure verifier consumes one capture per required deterministic case and declares passed checks, witnessed rejection or inconclusive evidence. It does not certify arbitrary code, evidence authenticity or complete behavior enumeration.

## Original verification scope

- Strict TypeScript, locked dependencies (RxJS 7.8.2, TypeScript 5.8.3).
- 13 new model test groups: manifest coverage, allowed trace membership, safety vs progress, unique trigger and deadline, short capture, causal role checks, connections/effects/terminal, assumptions/identity, invalid contracts, 27 three-case gate combinations, 450 bounded response oracle comparisons, witness IDs and traceability crosswalk.
- 9 new native test groups: five-scenario/36-obligation baseline, six deliberately faulty variants (queue, unshared, stale cache, extra retry, silence, late response), inadequate evidence, and failure precedence with an omitted case.
- Regression: all 130 previous CF-01–CF-05 test groups.

The native expected traces, intervals and obligations are in examples/CF-06-suite.json, separately from native fixture code; expected values and connection intervals are not computed by running the candidate. The bounded response oracle is independent of the verification function. Gate enumeration checks precedence and coverage. The suite asserts the exact named fixture interface; additional environment behavior outside the interface is not observed. Evidence references are fixture declarations, not authenticated external evidence.

The following CI record confirms execution of these tests.

## Executed verification — 2026-12-12

| Revision | CI | Result |
|---|---|---|
| [3fc6f14](https://github.com/hansschenker/rxjs-cf/commit/3fc6f14fa987bded8ca4f74f819b8ca48eb100c1) | [Initial run 48958719123](https://github.com/hansschenker/rxjs-cf/actions/runs/48958719123) | Strict compilation failed before tests ran |
| [6482997](https://github.com/hansschenker/rxjs-cf/commit/64829973542dbda169ed39b26f4faca2bd664d86) | [Corrected run 48958802433](https://github.com/hansschenker/rxjs-cf/actions/runs/48958802433) | 62 model + 90 native groups passed (152 total) |

The initial strict TypeScript check found TS7053 and TS7006 diagnostics caused by Array.isArray narrowing readonly typed arrays to any[] in contract validation. The corrective commit preserves the typed Case/Obligation iteration and typed Trace/Connection validation callbacks; strictness was not relaxed and the behavioral expectations were unchanged. No test execution is claimed for the failed compile.

The corrected CI job logs confirm locked installation, RxJS 7.8.2, TypeScript 5.8.3, successful strict model/native compilation, and both test suites passing.

| Final check | Observed result |
|---|---:|
| Prior CF-01–CF-05 regression groups | 130 passed |
| New CF-06 model groups | 13 passed |
| New CF-06 native groups | 9 passed |
| Cumulative named test groups | 152 passed, 0 failed |
| Native reference scenarios | 5/5 passed |
| Independently authored reference obligations | 36/36 passed |
| Business rules linked | 10 |
| Deliberate faulty native variants rejected | 6/6 |
| Three-case outcome combinations | 27 |
| Independent bounded response oracle cases | 450 |

The gate and bounded response counts and native baseline counts are printed in CI logs. The tests exercise allowed-trace membership, safety versus progress, causal provenance, cancellation, resource intervals, query-specific projection counts, terminal behavior, invalid or missing evidence and traceability. In particular the unshared mutant makes the same total number of project calls as the shared baseline in this schedule, but twice for query A rather than once for each query. Query-specific counts distinguish this defect. The stale-cache mutant emits identical scalar values at identical times, but violates the required role revision relation.

The baseline fixture is not an automatically generated business application; all expected behavior and input schedules are authored independently. The finite response checks are not a proof of unbounded eventuality. No claim of exhaustive mutation coverage or correctness of arbitrary implementations is made. The table above records the original run. The review below adds one test while keeping the original 36 obligations.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

Package version 0.6.0, same dependency lock records. No new dependency.

## Final review and acceptance

**21 December 2026 · Decision — accept CF-06 within its declared scope.** This closes [the six original foundations](CF-SYNTHESIS.md#acceptance-record). The review used the [pre-review revision](https://github.com/hansschenker/rxjs-cf/tree/27627f5dafe683aa89207969c778c9d95dc514ed), the [ADR-011 criteria](https://github.com/hansschenker/rxjs-cse-plan#adr-011--completion-of-the-conceptual-foundations) and the tests linked below.

### What a passing test missed

The requirement `R-sharing` says that a late viewer receives no replay. A and B joined at frames 0 and 2. Both were present when x arrived at 5. That schedule accepted both live sharing and replay of the latest value. All 36 checks could pass for the wrong policy.

We added C to the [native fixture](../tests/correctness.native.test.mjs) from frame 6 to 7. We kept the [independent expected trace H01](../examples/CF-06-suite.json) unchanged. A and B are the only intended recipients of x. C leaves before A and B, so it cannot cause the shared connection to close.

| Candidate | Who receives x | Source intervals | Verdict |
|---|---|---|---|
| Live sharing | A and B at 5 | 0–12 | All 36 obligations pass |
| Replay one value with reference counting | A and B at 5, C at 6 | 0–12 | H01 alone fails |
| Independent executions | A at 5, B at 7 | 0–8, 2–12, 6–7 | Delivery, lifetime and projection counts differ |

**A requirement needs a scenario in which breaking it changes something we observe.** Here the difference appears at a new viewer, even though the shared source and inner lifetimes are identical.

### Why the scoped claim holds

| Review question | Evidence and finding |
|---|---|
| Can the requirement be traced to an observation? | The [crosswalk](../examples/CF-06-traceability.json) connects ten rules to decisions, stages and 36 obligations across five cases. The specification and candidate code are separate. |
| Can a plausible implementation be rejected? | Seven deliberate faults are rejected. The new replay case complements the stale revision, queue, missing sharing, extra retry, missing response and late response cases. |
| Can missing evidence produce a false pass? | The [model checks](../tests/correctness.model.test.mjs) cover missing assumptions, insufficient capture, 27 combinations of case outcomes and 450 finite response cases. Unusable evidence stays inconclusive. An admissible failure takes precedence over missing cases. |
| Where does the claim end? | One deterministic capture per declared case, named connections and finite deadlines. Unbounded progress, evidence authenticity, external effects and general compiler correctness remain outside the claim. |

A clean locked install with Node 24.24.0, TypeScript 5.8.3 and RxJS 7.8.2 reproduced **152/152** original tests. After the change the [CF-01 through CF-06 suites](https://github.com/hansschenker/rxjs-cf/actions/runs/50765991623) passed **62 model + 91 native = 153 tests**, including 13 model and 10 native CF-06 tests. The [contract file](CF-06-contract.json) retains candidate status for schema adoption. No production integration is implied.
