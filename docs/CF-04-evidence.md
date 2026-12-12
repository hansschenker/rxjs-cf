# CF-04 — Verification evidence

**Date:** 2026-12-12 · **Status:** scoped model and native CI passed; scoped conceptual acceptance recorded on 2026-12-12.

## Scope

This milestone implements two dependency-free reference profiles (sampled integer regulation and numeric subscription feedback) and native RxJS witnesses. The exact zero-lag band proof is in [CF-04](CF-04.md). The general feedback/control concepts are informed by the pinned First Principles preview and Formal Way composition/ownership guidance; canonical operator models remain there.

## Authored verification

- Strict TypeScript, locked dependency installation (RxJS 7.8.2, TypeScript 5.8.3, same dependency tree).
- 12 new model groups: literal thresholds/trace, invariant (42 transition cases), finite recovery (108 starting states), lag counterexample, guards, retry/repeat count/terminal behavior, zero initialization, stale/cancel, bounded feedback ledger exploration through depth five for eight policies, contract validation.
- 12 new native groups: literal simulation, timed cancellation, independent/shared state, 1,452 finite recurrence-wiring cases, lag witness, numeric retry/repeat/cancel, 128 scripted numeric reconnect cases, delay cancellation, notifier terminal behavior and value expansion.
- Regression: all 82 prior CF-01–CF-03 groups.

Native simulation calls the same pure transition as the reference model, so comparison checks wiring, not independent plant semantics. Separate literal expected traces and a conditional arithmetic argument are included. The scripted subscription comparisons additionally use an independent count/terminal oracle. Bounded exploration is not universal termination or arbitrary feedback-graph verification. The model ledger records logical connection actions, not exact native teardown micro-order.

The following CI record confirms execution of these tests.

## Executed verification — 2026-12-12

[GitHub Actions run 48952539335](https://github.com/hansschenker/rxjs-cf/actions/runs/48952539335) completed successfully on [ca2933f](https://github.com/hansschenker/rxjs-cf/commit/ca2933fce02e88409c840655581351c82095fb73). The job logs were inspected: locked installation, RxJS 7.8.2 and TypeScript 5.8.3, strict model/native compilation, and both Node test suites passed.

| Check | Observed result |
|---|---:|
| Cumulative model groups | 38 passed, 0 failed |
| Cumulative native groups | 68 passed, 0 failed |
| Total CF-01–CF-04 | 106 passed, 0 failed |
| Prior CF-01–CF-03 regressions | 82 passed |
| New CF-04 model/native groups | 12 / 12 |
| All integer band transitions (zero lag) | 42 |
| Finite recovery starting states | 108 |
| Recovery frontier transitions | 60,192 |
| Subscription-feedback bounded trace prefixes | 55,182 |
| Subscription-feedback transition checks | 55,174 |
| Native recurrence wiring cases | 1,452 |
| Native numeric subscription-feedback cases | 128 |

The exploration and comparison counts are printed in CI logs. The 42 band cases cover all 7 integer temperatures, 2 prior commands and 3 disturbances. Recovery checks every initial integer temperature outside [17,23] in [-10,50] for both commands, exploring and deduplicating the state frontier through the initial distance bound. The subscription explorer starts from eight finite policy/count combinations (retry or repeat, counts 0–3) and explores its generated event prefixes through depth five. The native recurrence suite checks words of length 0–4 over {-1,0,1}, three starting temperatures, two modes and two actuator lags. Its oracle reuses the pure transition; independent literal traces and the mathematical invariant/progress argument are separate evidence. The numeric retry/repeat suite additionally compares a separate budget/terminal oracle on 128 scripted cases.

The one-sample delay witness reaches 24 from 20 under zero disturbance and prior heating on, while the zero-lag sequence returns to 20. This counterexample invalidates the zero-lag band guarantee under the changed assumption; it is not proof of general delayed-system instability. Native retry delay and notifier cases are characterization witnesses outside the pure numeric reference profile.

No failed check was observed. This evidence update changes documentation only. No new dependency or canonical CSE schema is adopted.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

Package version 0.4.0, same locked dependencies. No new dependency.

## Review

Proceeding to CF-04 was authorized by Hans Schenker on 2026-12-12; consistent with the established sequential CF review practice this records CF-03 scoped acceptance. Hans Schenker authorized CF-05 on 2026-12-12; this is recorded as scoped CF-04 acceptance under the sequential review practice. The reference model is a simulation and not a hardware controller. Candidate contract fields remain outside adopted CSE schema/runtime scope.
