# CF-03 — Verification evidence

**Date:** 2026-12-12 · **Status:** authored; CI pending.

## Provenance and scope

Formal Way commit 9034dadb805bf0a6e45801e05f2d83cf7290eca3, M03 blob fccbc8e84fb7764b3491d9b54550f379434ac6ef and Composition and Ownership blob 6917db503e0945bc6e8169059f43a0ce13bb2706 underpin this contract. The bounded local-model composition kernel is not replaced or reimplemented here. This milestone contributes a pure global macrostep reference profile and a native workflow witness.

## Authored verification

- Strict TypeScript for the model and native realization; pinned RxJS 7.8.2 / TypeScript 5.8.3; locked install.
- 11 new model test groups: literal initialization, timing/identity, main trace, completion, failures, sharing, reset, ordering, contract coverage, completion flush while an older inner is active (including obsolete same-generation signals), and bounded event exploration (depth six). The explorer uses an independent resource ledger to replay actions and verify correspondence to stable state plus safety conditions.
- 17 new native test groups: lazy/shared connection, burst, main trace and cross-model witness, completion, source/inner/projection errors, overlapping consumers, no replay and distinct memory, reset, tie ordering, initialization/reverse cancellation, ownership placement and reentry counterexample, completion flush superseding active work, and a terminal error delivered to both overlapping consumers.
- Regression: all 54 previous CF-01/CF-02 test groups.
- The selected live-search cross-model comparison uses independent literal timed notifications and named source/inner intervals, not the native implementation as its own oracle.

These counts describe authored tests, not passing results until CI execution is confirmed. The explorer covers only its finite generated alphabet and depth, not all event sequences. Logical timer reservations are not native timer allocations. The model assumes sequential macrosteps and trusted typed events, not arbitrary reentrant native execution.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

No new dependency was introduced; package version is 0.3.0. The existing dependency lockfile is retained with updated root project version.

## Review

CF-02 was accepted by Hans Schenker within its declared conceptual scope on 2026-12-12. CF-03 is submitted for review after verification. No candidate RIM metadata, strategy vocabulary, optimization engine, general graph interpreter or CSE runtime changes are adopted automatically.
