# CF-05 — Verification evidence

**Date:** 2026-12-12 · **Status:** scoped model and native CI passed; scoped conceptual acceptance recorded on 2026-12-12.

## Scope and provenance

CF-05 reuses the V/N/L/E hierarchy from CF-02 and pinned upstream M04, with addressed observations, named connection intervals, explicit effect order and a selected causal overlay. The pure model compares finite declared trace captures and recorded behavior sets. It does not certify that evidence is true, that enumeration is complete, or that all contexts preserve equivalence.

## Authored verification

- Strict TypeScript, locked dependency installation (RxJS 7.8.2, TypeScript 5.8.3).
- 11 new model test groups: exact projections, temporal/terminal differences, lifetime and effect lanes, causality, invalid/incomplete capture, set relations, 49 pairs and 343 triples of nonempty subsets of three recorded behaviors, 196 finite trace-pair/level comparisons, addressed ordering and contract coverage.
- 13 new native test groups: positive map-fusion cases, delay and terminal distinctions, named source connection timing, effect placement, causal join, addressed reentry/dispatch, temporal context, capacity-one specialization, eager projection, retry count and the finite-horizon/later-progress discriminator.
- Regression: all 106 prior CF-01–CF-04 groups.

The finite set oracle uses bit-mask inclusion independently of the classifier. The native adapter captures actual timed notifications and named TestScheduler source/inner subscription intervals; its scenarios declare selected effects and a finite observation horizon. Literal native expectations provide evidence independently of the comparator. Finite set comparisons concern recorded projections; the test corpus is not a proof of global program equivalence or congruence.

The following CI records confirm the execution of these tests.

## Executed verification — 2026-12-12

| Revision | CI | Result |
|---|---|---|
| [97f7fd5](https://github.com/hansschenker/rxjs-cf/commit/97f7fd5c9017839a81375b27678bbbf17acd1f41) | [Initial run 48954653577](https://github.com/hansschenker/rxjs-cf/actions/runs/48954653577) | 49 model + 80 native groups passed (129 total) |
| [febc70d](https://github.com/hansschenker/rxjs-cf/commit/febc70de53c3a67980c1ff942d2387cb8582b269) | [Follow-up run 48954772046](https://github.com/hansschenker/rxjs-cf/actions/runs/48954772046) | 49 model + 81 native groups passed (130 total) |

Both runs completed successfully. The job logs confirm pinned RxJS 7.8.2 and TypeScript 5.8.3, strict compilation, locked dependency installation and passing model/native suites. The follow-up adds one native finite-horizon witness and clarifies documentation; no production comparison code changed.

| Final check | Observed result |
|---|---:|
| Prior CF-01–CF-04 regression groups | 106 passed |
| New CF-05 model groups | 11 passed |
| New CF-05 native groups | 13 passed |
| Cumulative named test groups | 130 passed, 0 failed |
| Finite behavior-set pair classifications | 49 |
| Finite behavior-set triple checks | 343 |
| Observation hierarchy comparisons | 196 |

The set tests enumerate all seven nonempty subsets of three distinct fixture behaviors. A separate bit-mask oracle checks each pair relation. Triple checks exercise transitivity of inclusion and equality. The hierarchy tests compare seven valid fixture traces at four observation levels and check the implication from stronger agreement to weaker agreement. These are finite checks of the implementation, not a proof for arbitrary programs.

Native tests record selected timed notifications, named source/inner subscription intervals and explicit effect events. Independent literal expectations are asserted as well as comparisons. The temporal-context witness distinguishes value-equivalent standalone fragments after applying the same takeUntil context. The causal witness distinguishes identical scalar notifications using selected role revisions. The horizon witness confirms agreement through frame 20 and disagreement at frame 40 for timer(30) versus NEVER; the earlier capture is rejected for the later horizon.

No failed check was observed in either run. This evidence update is documentation only. Recorded-set classification does not certify complete behavior enumeration. Instrumentation, environment correspondence, normalization, context admissibility and independently derived obligations remain evidence requirements. No automatic optimization or universal congruence is established.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

Package version 0.5.0; same locked dependency records, no new dependencies.

## Review

Proceeding to CF-05 was authorized by Hans Schenker on 2026-12-12. Consistent with the sequential CF review practice this records CF-04 scoped conceptual acceptance. Hans Schenker accepted CF-05 within its declared scope on 2026-12-12 and authorized CF-06. No automatic optimizer, candidate CSE schema adoption, universal equality or proof of arbitrary workflow substitution is claimed.
