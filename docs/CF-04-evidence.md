# CF-04 — Verification evidence

**Date:** 2026-12-12 · **Status:** authored; CI pending.

## Scope

This milestone implements two dependency-free reference profiles (sampled integer regulation and numeric subscription feedback) and native RxJS witnesses. The exact zero-lag band proof is in [CF-04](CF-04.md). The general feedback/control concepts are informed by the pinned First Principles preview and Formal Way composition/ownership guidance; canonical operator models remain there.

## Authored verification

- Strict TypeScript, locked dependency installation (RxJS 7.8.2, TypeScript 5.8.3, same dependency tree).
- 12 new model groups: literal thresholds/trace, invariant (42 transition cases), finite recovery (108 starting states), lag counterexample, guards, retry/repeat count/terminal behavior, zero initialization, stale/cancel, bounded feedback ledger exploration through depth five for eight policies, contract validation.
- 12 new native groups: literal simulation, timed cancellation, independent/shared state, 1,452 finite recurrence-wiring cases, lag witness, numeric retry/repeat/cancel, 128 scripted numeric reconnect cases, delay cancellation, notifier terminal behavior and value expansion.
- Regression: all 82 prior CF-01–CF-03 groups.

Native simulation calls the same pure transition as the reference model, so comparison checks wiring, not independent plant semantics. Separate literal expected traces and a conditional arithmetic argument are included. The scripted subscription comparisons additionally use an independent count/terminal oracle. Bounded exploration is not universal termination or arbitrary feedback-graph verification. The model ledger records logical connection actions, not exact native teardown micro-order.

All counts above describe authored tests until CI results are recorded.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

Package version 0.4.0, same locked dependencies. No new dependency.

## Review

Proceeding to CF-04 was authorized by Hans Schenker on 2026-12-12; consistent with the established sequential CF review practice this records CF-03 scoped acceptance. CF-04 awaits review after verification. The reference model is a simulation and not a hardware controller. Candidate contract fields remain outside adopted CSE schema/runtime scope.
