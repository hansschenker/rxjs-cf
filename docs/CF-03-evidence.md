# CF-03 — Verification evidence

**Date:** 2026-12-12 · **Status:** scoped model and native CI passed; scoped conceptual acceptance recorded on 2026-12-12.

## Provenance and scope

Formal Way commit 9034dadb805bf0a6e45801e05f2d83cf7290eca3, M03 blob fccbc8e84fb7764b3491d9b54550f379434ac6ef and Composition and Ownership blob 6917db503e0945bc6e8169059f43a0ce13bb2706 underpin this contract. The bounded local-model composition kernel is not replaced or reimplemented here. This milestone contributes a pure global macrostep reference profile and a native workflow witness.

## Authored verification

- Strict TypeScript for the model and native realization; pinned RxJS 7.8.2 / TypeScript 5.8.3; locked install.
- 11 new model test groups: literal initialization, timing/identity, main trace, completion, failures, sharing, reset, ordering, contract coverage, completion flush while an older inner is active (including obsolete same-generation signals), and bounded event exploration (depth six). The explorer uses an independent resource ledger to replay actions and verify correspondence to stable state plus safety conditions.
- 17 new native test groups: lazy/shared connection, burst, main trace and cross-model witness, completion, source/inner/projection errors, overlapping consumers, no replay and distinct memory, reset, tie ordering, initialization/reverse cancellation, ownership placement and reentry counterexample, completion flush superseding active work, and a terminal error delivered to both overlapping consumers.
- Regression: all 54 previous CF-01/CF-02 test groups.
- The selected live-search cross-model comparison uses independent literal timed notifications and named source/inner intervals, not the native implementation as its own oracle.

The following CI records confirm the execution of these tests. The explorer covers only its finite generated alphabet and depth, not all event sequences. Logical timer reservations are not native timer allocations. The model assumes sequential macrosteps and trusted typed events, not arbitrary reentrant native execution.

## Executed verification — 2026-12-12

| Revision | CI | Result |
|---|---|---|
| [f77cb6a](https://github.com/hansschenker/rxjs-cf/commit/f77cb6a2f0c1e3d436e4a6ca99e24cd1058bce1f) | [Initial run 48950426708](https://github.com/hansschenker/rxjs-cf/actions/runs/48950426708) | 25 model + 54 native groups passed (79 total) |
| [1a65109](https://github.com/hansschenker/rxjs-cf/commit/1a65109f49ce4865094736c006d68332bd368cc4) | [Follow-up run 48950567461](https://github.com/hansschenker/rxjs-cf/actions/runs/48950567461) | 26 model + 56 native groups passed (82 total) |

Both runs completed successfully. The job logs confirm the pinned RxJS 7.8.2 and TypeScript 5.8.3, successful locked installation and strict model/native compilation. The second run adds one model and two native regression groups for completion-flush supersession, stale same-generation notifications, and terminal error addressed to two overlapping consumers. No executable production code changed between these two runs.

| Final check | Observed result |
|---|---:|
| CF-01/CF-02 prior regression groups | 54 passed |
| CF-03 new model groups | 11 passed |
| CF-03 new native groups | 17 passed |
| Cumulative named test groups | 82 passed, 0 failed |
| CF-03 bounded trace prefixes | 35,700 |
| CF-03 transition/resource-ledger checks | 35,699 |

The bounded explorer checks all prefixes through depth six of its explicitly generated state-dependent event domain, not all valid workflow executions. The independent ledger checks logical resource attachment, release and state correspondence at each generated transition. The main native/model comparison verifies literal notifications at times 6, 9, 12, 18 and source/inner connection intervals [0,14], [4,10], [10,18]. Native reentrancy, reset and sharing examples characterize actual RxJS behavior; they do not imply that the pure reference profile reproduces arbitrary nested call stacks or scheduler allocation behavior.

No failed check was observed in either run. The evidence update is documentation only. The candidate execution contract is not a general interpreter, unrestricted equivalence proof or automatically adopted CSE schema.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

No new dependency was introduced; package version is 0.3.0. The existing dependency lockfile is retained with updated root project version.

## Review

CF-02 was accepted by Hans Schenker within its declared conceptual scope on 2026-12-12. Hans Schenker authorized CF-04 on 2026-12-12; this is recorded as scoped CF-03 acceptance under the sequential review practice. No candidate RIM metadata, strategy vocabulary, optimization engine, general graph interpreter or CSE runtime changes are adopted automatically.
