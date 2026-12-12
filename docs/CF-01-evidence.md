# CF-01 — Verification evidence

**Date:** 2026-12-12 · **Target:** RxJS 7.8.2 · **Status:** local and CI reference-model checks and native RxJS checks passed; conceptual acceptance recorded on 2026-12-12.

## Executed evidence

Environment: Node.js 22.16.0, npm 10.9.2, globally installed TypeScript 5.8.3. `npm run test:model` compiled the pure model with strict TypeScript checking and executed the Node test runner. No RxJS dependency was installed for this check.

| Check | Result |
|---|---|
| Strict TypeScript model compilation | Passed |
| Named model test groups | 7 passed, 0 failed |
| Bounded trace-prefix exploration | 88,896 prefixes, including the empty prefix; 88,895 transitions |
| Coherence and freshness | Passed on explored traces |
| Publication at most once per revision | Passed on explored traces |
| Terminal absorption / cancellation | Passed on explored traces |
| Conditional progress at completion of the required pair | Passed on explored traces |
| Explicit expected sequences, duplicate, stale, invalid IDs and failure | Passed |

Exploration domain: a finite event alphabet of first/second revision results for two roles, two representative branch failures, outer completion, outer error and cancellation; begin events are added only when legal and advance revision 1 then 2. All event sequences through length five within this generated domain are explored, including stale and post-terminal signals abstracted by the model. This is a bounded invariant check of the specification, not proof that arbitrary RxJS graphs conform. The reference model does not execute timers or subscriptions. The progress check is conditional on both slots becoming available; it is not a proof of eventual external delivery. It uses fixed expected branch values and separately checks identity, multiplicity and terminal behavior.

## Original local native verification blocker (resolved by CI)

Five native RxJS test groups are in `tests/native.test.mjs`. They cover the synchronous diamond witness, coherent projection, latest-only virtual-time output and subscription intervals, first-value selection, independent cold execution, missing results, errors and teardown. The expected traces are authored independently from the realization. Native type-check and runtime tests could not be verified during the initial local authoring session. The following CI record supersedes that limitation.

The attempted `npm view rxjs@7.8.2 version --fetch-retries=0 --fetch-timeout=5000` failed with `EAI_AGAIN` resolving registry.npmjs.org. Native compilation could not resolve the `rxjs` module; consequently no native test run or successful type-check is claimed. A package lock is not generated. Once dependencies are available, run `npm install` (pins RxJS 7.8.2 and TypeScript 5.8.3) and `npm test`. Review the resulting evidence before changing status.

## CI verification — 2026-12-12

[GitHub Actions run 48948471237](https://github.com/hansschenker/rxjs-cf/actions/runs/48948471237) completed the Verify CF-01 job successfully at commit [98e2351](https://github.com/hansschenker/rxjs-cf/commit/98e235120f678707dccd4ea2b291a9f050be5f07). The job logs confirm RxJS 7.8.2 and TypeScript 5.8.3. Both strict TypeScript compilations and all 12 named test groups passed: seven pure-model groups and five native RxJS groups. The bounded explorer again checked 88,896 trace prefixes and 88,895 transitions.

The native suite confirms the literal diamond traces, coherent projection, virtual-time latest-only result and exact inner subscription intervals, first-result selection, lazy independent cold connections, empty-branch failure, explicit cancellation and branch/outer error teardown, within the tested examples. This resolves the initial local npm DNS blocker for the tested revision. It is not exhaustive equivalence of the native realization to the model, a proof of arbitrary graph consistency or evidence of general keyed joins.

The CI workflow installs version-pinned direct dependencies without a committed lockfile. Exact transitive dependency reproducibility is therefore not established. This evidence update changes documentation only; the runtime and test sources are unchanged. Conceptual acceptance and adoption of the candidate policy remain separate review decisions.

## Publication and review

The target repository `hansschenker/rxjs-cf` was confirmed to exist but was initially empty. GitHub's contents write API returned HTTP 403 `Resource not accessible by integration` when attempting its initial README commit. After Hans Schenker restored write access on 2026-12-12, README initialization succeeded at commit [2e00899](https://github.com/hansschenker/rxjs-cf/commit/2e008991bad0ee622c9e1fd22c280c9d0e10ba9b). The complete 12-file project was published at [aa7e82e](https://github.com/hansschenker/rxjs-cf/commit/aa7e82ec963a57a40838915ddc3261f42e799fd9). A documentation-only clarification at d375b05 distinguishes the shared initialized producer from its two branch subscriptions. The source, model, tests and configuration blobs match the prepared project. A local rerun of `npm run test:model` on the prepared project again passed all seven test groups and explored 88,896 trace prefixes. The prior ADR-011 and Knowledge Web registration already exist.

Hans Schenker reviewed the work and accepted CF-01 for its declared conceptual scope on 2026-12-12, authorizing CF-02. No existing RIM schema, strategy registry or CSE runtime was changed. The candidate consistency policy is a cross-cutting requirement rather than an adopted operator family. Review scope, assumptions, vocabulary and the illustrative realization before adoption.
