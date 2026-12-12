# CF-06 — Verification evidence

**Date:** 2026-12-12 · **Status:** authored; CI pending.

## Scope and provenance

CF-06 reuses CF-05 projectTrace/compareTraces and the earlier reference realizations. The reviewed finite contract is independent of the native candidates. The pure verifier consumes one capture per required deterministic case and declares passed checks, witnessed rejection or inconclusive evidence. It does not certify arbitrary code, evidence authenticity or complete behavior enumeration.

## Authored verification

- Strict TypeScript, locked dependencies (RxJS 7.8.2, TypeScript 5.8.3).
- 13 new model test groups: manifest coverage, allowed trace membership, safety vs progress, unique trigger and deadline, short capture, causal role checks, connections/effects/terminal, assumptions/identity, invalid contracts, 27 three-case gate combinations, 450 bounded response oracle comparisons, witness IDs and traceability crosswalk.
- 9 new native test groups: five-scenario/36-obligation baseline, six deliberately faulty variants (queue, unshared, stale cache, extra retry, silence, late response), inadequate evidence, and failure precedence with an omitted case.
- Regression: all 130 previous CF-01–CF-05 test groups.

The native expected traces, intervals and obligations are in examples/CF-06-suite.json, separately from native fixture code; expected values and connection intervals are not computed by running the candidate. The bounded response oracle is independent of the verification function. Gate enumeration checks precedence and coverage. The suite asserts the exact named fixture interface; additional environment behavior outside the interface is not observed. Evidence references are fixture declarations, not authenticated external evidence.

These are authored counts until CI results are recorded.

## Reproduce

~~~sh
npm ci --ignore-scripts
npm test
~~~

Package version 0.6.0, same dependency lock records. No new dependency.

## Review and closure

Hans Schenker approved CF-05 and authorized the final CF-06 milestone on 2026-12-12. Scoped CF-05 acceptance is recorded. CF-06 is submitted for final conceptual review after passing verification. Completion of the six-milestone implementation series is distinct from final acceptance of the declared conceptual closure scope, integration into CSE, and verification of arbitrary workflows.
