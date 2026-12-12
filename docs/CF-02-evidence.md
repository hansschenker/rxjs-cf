# CF-02 — Verification evidence

**Date:** 2026-12-12 · **Status:** model and native CI checks passed; conceptual acceptance recorded on 2026-12-12.

## Inherited evidence

The [Topology and Policy M04 catalogue](https://github.com/hansschenker/rxjs-topology-policy/blob/ee19e524babefb0451f79b04ab3c65cea3c84c42/algebra.json) is pinned at commit ee19e524babefb0451f79b04ab3c65cea3c84c42, blob f400936afc9218b3afc513c7285080db9bbf12e5. Its [accepted run](https://github.com/hansschenker/rxjs-topology-policy/actions/runs/47344492018) reports 27 law/counterexample regressions passed. This is inherited evidence, not a newly executed CF-02 result.

The local native suite adapts upstream test/algebra.test.mjs blob a8dfe22b2375ce1ff788ed111e2947ab1a3f41a5. It reuses A01–A14 and C01–C12, replaces A15 with a local ordered-description analogue, and adds seven focused witnesses. The original A15 policy adapter test is not reimplemented locally.

## Authored test scope

- Run strict TypeScript for both existing and new model/native files; positive and two negative composition type assertions.
- Model: 8 new test groups, 384 individual missing/unknown/violated guard cases, 60 observation-level cases, 364 finite input words (3 algebra relations per word), plus literal trace and invalid-input tests.
- Native: 34 new test groups (14 upstream law cases, 12 upstream counterexamples, 1 local A15 analogue, 7 supplementary witnesses).
- Regression: CF-01's 7 model and 5 native tests.

The run below confirms these test counts. The finite-word machine tests compare actual state and output; literal and negative examples are independently expected. The upstream replay is regression evidence. The guard tests verify the assessor's declared decision rules, not the truth of supplied references.

## Executed CI verification — 2026-12-12

[GitHub Actions run 48949410116](https://github.com/hansschenker/rxjs-cf/actions/runs/48949410116) completed successfully on commit [8525c5b](https://github.com/hansschenker/rxjs-cf/commit/8525c5bf03a40e8081913c3e35007300ceced322). The job logs were inspected: locked installation using npm ci, the version check (RxJS 7.8.2 and TypeScript 5.8.3), both strict TypeScript compilation steps and all tests succeeded.

| Check | Observed result |
|---|---:|
| Combined model test groups | 15 passed, 0 failed |
| Combined native RxJS test groups | 39 passed, 0 failed |
| Total (CF-01 + CF-02) | 54 passed, 0 failed |
| New CF-02 model / native groups | 8 / 34 |
| CF-01 regression groups | 12 passed |
| Individual guard rejection cases | 384 |
| Law × observation level cases | 60 |
| Finite input words (length 0–5) | 364 |
| Algebra relations checked per word | 3 (associativity, left identity, right identity) |
| CF-01 bounded trace prefixes | 88,896 |
| CF-01 transitions | 88,895 |

The counts of 384 and 364 and the CF-01 exploration counts are explicitly printed in the CI logs. The 60 observation cases and three relations per word follow from the passing test loops. The successful strict compiler check includes the negative type assertions, which would fail if the incompatible composition were accepted without an expected diagnostic. The native suite includes the A15 local analogue, not the original policy compiler test. The lockfile contains the pinned direct and transitive package records; npm ci succeeded without regenerating it.

No failed check or unexpected result was observed in this run. This documentation-only update does not alter executable code or dependencies. Evidence does not establish unrestricted equivalence or certify that a particular future workflow satisfies the law's conditions. CF-02 was subsequently accepted by Hans Schenker within its declared conceptual scope on 2026-12-12.

## Reproducibility

Package version 0.2.0 pins RxJS 7.8.2 and TypeScript 5.8.3. The new lockfile reuses exactly matching dependency package records (including tslib 2.8.1 and integrity hashes) from [Formal Way package-lock.json](https://github.com/hansschenker/rxjs-formal-way/blob/main/package-lock.json), blob f46869ac100b2f87136c44f3f7776867d6490a14, with this repository's root metadata. CI now uses npm ci, which verifies the manifest/lock consistency and installs the locked tree. No extra library dependency is added.

~~~sh
npm ci --ignore-scripts
npm test
~~~

## Limits and review

No automatic optimizer, unrestricted equivalence theorem, general reentrant interpreter, causal graph inference or proof of arbitrary callback purity is claimed. CF-01 and CF-02 are accepted for their declared conceptual scopes by Hans Schenker on 2026-12-12. CF-03 was authorized. Acceptance does not adopt either candidate schema or authorize an automatic optimizer.
