# CF-01 — Verification evidence

**Date:** 2026-12-12 · **Target:** RxJS 7.8.2 · **Status:** local reference-model checks passed; native verification and review pending.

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

## Prepared but not executed

Five native RxJS test groups are in `tests/native.test.mjs`. They cover the synchronous diamond witness, coherent projection, latest-only virtual-time output and subscription intervals, first-value selection, independent cold execution, missing results, errors and teardown. The expected traces are authored independently from the realization. Native type-check and runtime tests are not verified.

The attempted `npm view rxjs@7.8.2 version --fetch-retries=0 --fetch-timeout=5000` failed with `EAI_AGAIN` resolving registry.npmjs.org. Native compilation could not resolve the `rxjs` module; consequently no native test run or successful type-check is claimed. A package lock is not generated. Once dependencies are available, run `npm install` (pins RxJS 7.8.2 and TypeScript 5.8.3) and `npm test`. Review the resulting evidence before changing status.

## Publication and review

The target repository `hansschenker/rxjs-cf` was confirmed to exist but was initially empty. GitHub's contents write API returned HTTP 403 `Resource not accessible by integration` when attempting its initial README commit. After Hans Schenker restored write access on 2026-12-12, README initialization succeeded at commit [2e00899](https://github.com/hansschenker/rxjs-cf/commit/2e008991bad0ee622c9e1fd22c280c9d0e10ba9b). The prepared repository files are being published in the subsequent commit. A local rerun of `npm run test:model` on the prepared project again passed all seven test groups and explored 88,896 trace prefixes. The prior ADR-011 and Knowledge Web registration already exist.

The conceptual contract is submitted for review, not declared accepted. No existing RIM schema, strategy registry or CSE runtime was changed. The candidate consistency policy is a cross-cutting requirement rather than an adopted operator family. Review scope, assumptions, vocabulary and the illustrative realization before adoption.
