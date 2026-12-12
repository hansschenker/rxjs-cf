# CF-06 — Verification evidence

**Date:** 2026-12-12 · **Status:** scoped model and native CI passed; final conceptual review pending.

## Scope and provenance

CF-06 reuses CF-05 projectTrace/compareTraces and the earlier reference realizations. The reviewed finite contract is independent of the native candidates. The pure verifier consumes one capture per required deterministic case and declares passed checks, witnessed rejection or inconclusive evidence. It does not certify arbitrary code, evidence authenticity or complete behavior enumeration.

## Authored verification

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

The baseline fixture is not an automatically generated business application; all expected behavior and input schedules are authored independently. The finite response checks are not a proof of unbounded eventuality. No claim of exhaustive mutation coverage or correctness of arbitrary implementations is made. The conceptual contract and synthesis await final acceptance. This evidence update is documentation-only, with no change to the tested executable code or dependency lock.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

Package version 0.6.0, same dependency lock records. No new dependency.

## Review and closure

Hans Schenker approved CF-05 and authorized the final CF-06 milestone on 2026-12-12. Scoped CF-05 acceptance is recorded. CF-06 is submitted for final conceptual review with passing CI evidence. Completion of the six-milestone implementation series is distinct from final acceptance of the declared conceptual closure scope, integration into CSE, and verification of arbitrary workflows.
