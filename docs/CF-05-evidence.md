# CF-05 — Verification evidence

**Date:** 2026-12-12 · **Status:** authored; CI pending.

## Scope and provenance

CF-05 reuses the V/N/L/E hierarchy from CF-02 and pinned upstream M04, with addressed observations, named connection intervals, explicit effect order and a selected causal overlay. The pure model compares finite declared trace captures and recorded behavior sets. It does not certify that evidence is true, that enumeration is complete, or that all contexts preserve equivalence.

## Authored verification

- Strict TypeScript, locked dependency installation (RxJS 7.8.2, TypeScript 5.8.3).
- 11 new model test groups: exact projections, temporal/terminal differences, lifetime and effect lanes, causality, invalid/incomplete capture, set relations, 49 pairs and 343 triples of nonempty subsets of three recorded behaviors, 196 finite trace-pair/level comparisons, addressed ordering and contract coverage.
- 13 new native test groups: positive map-fusion cases, delay and terminal distinctions, named source connection timing, effect placement, causal join, addressed reentry/dispatch, temporal context, capacity-one specialization, eager projection, retry count and the finite-horizon/later-progress discriminator.
- Regression: all 106 prior CF-01–CF-04 groups.

The finite set oracle uses bit-mask inclusion independently of the classifier. The native adapter captures actual timed notifications and named TestScheduler source/inner subscription intervals; its scenarios declare selected effects and a finite observation horizon. Literal native expectations provide evidence independently of the comparator. Finite set comparisons concern recorded projections; the test corpus is not a proof of global program equivalence or congruence.

These are authored counts until CI is confirmed.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

Package version 0.5.0; same locked dependency records, no new dependencies.

## Review

Proceeding to CF-05 was authorized by Hans Schenker on 2026-12-12. Consistent with the sequential CF review practice this records CF-04 scoped conceptual acceptance. CF-05 awaits review after verification. No automatic optimizer, candidate CSE schema adoption, universal equality or proof of arbitrary workflow substitution is claimed.
