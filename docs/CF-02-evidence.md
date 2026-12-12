# CF-02 — Verification evidence

**Date:** 2026-12-12 · **Status:** implementation prepared; CI execution pending at publication.

## Inherited evidence

The [Topology and Policy M04 catalogue](https://github.com/hansschenker/rxjs-topology-policy/blob/ee19e524babefb0451f79b04ab3c65cea3c84c42/algebra.json) is pinned at commit ee19e524babefb0451f79b04ab3c65cea3c84c42, blob f400936afc9218b3afc513c7285080db9bbf12e5. Its [accepted run](https://github.com/hansschenker/rxjs-topology-policy/actions/runs/47344492018) reports 27 law/counterexample regressions passed. This is inherited evidence, not a newly executed CF-02 result.

The local native suite adapts upstream test/algebra.test.mjs blob a8dfe22b2375ce1ff788ed111e2947ab1a3f41a5. It reuses A01–A14 and C01–C12, replaces A15 with a local ordered-description analogue, and adds seven focused witnesses. The original A15 policy adapter test is not reimplemented locally.

## Planned execution

- Run strict TypeScript for both existing and new model/native files; positive and two negative composition type assertions.
- Model: 8 new test groups, 384 individual missing/unknown/violated guard cases, 60 observation-level cases, 364 finite input words (3 algebra relations per word), plus literal trace and invalid-input tests.
- Native: 34 new test groups (14 upstream law cases, 12 upstream counterexamples, 1 local A15 analogue, 7 supplementary witnesses).
- Regression: CF-01's 7 model and 5 native tests.

These are authored test counts, not passing results until CI completes. The finite-word machine tests compare actual state and output; literal and negative examples are independently expected. The upstream replay is regression evidence. The guard tests verify the assessor's declared decision rules, not the truth of supplied references.

## Reproducibility

Package version 0.2.0 pins RxJS 7.8.2 and TypeScript 5.8.3. The new lockfile reuses exactly matching dependency package records (including tslib 2.8.1 and integrity hashes) from [Formal Way package-lock.json](https://github.com/hansschenker/rxjs-formal-way/blob/main/package-lock.json), blob f46869ac100b2f87136c44f3f7776867d6490a14, with this repository's root metadata. CI now uses npm ci, which verifies the manifest/lock consistency and installs the locked tree. No extra library dependency is added.

~~~sh
npm ci --ignore-scripts
npm test
~~~

## Limits and review

No automatic optimizer, unrestricted equivalence theorem, general reentrant interpreter, causal graph inference or proof of arbitrary callback purity is claimed. CF-01 is accepted for its declared conceptual scope by Hans Schenker on 2026-12-12; that does not adopt its candidate RIM schema or close CF-02. The latter awaits review of this milestone's conceptual contract and evidence.
