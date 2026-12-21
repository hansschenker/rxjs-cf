# CF-07 — Verification and review

**21 December 2026 · RxJS 7.8.2 · TypeScript 5.8.3 · Node 24.24.0**

**Decision.** Accept the [Reactive Lifetime Model](CF-07.md) within the declared teaching and reference scope. The three questions distinguish a queued value from an active request, an input stop from a workflow stop, and a shared observation from the resource it observes. This extension leaves the [six original acceptance decisions](CF-SYNTHESIS.md#acceptance-record) unchanged.

## Evidence

The [reference contract](CF-07-contract.json) fixes the expected example traces. The [pure model](../src/lifetime.ts) consumes delivered events without importing RxJS. The [native realization](../src/lifetime.native.ts) selects the control boundary before subscribing. Tests observe actual source, control and inner subscription intervals as well as notifications and projection calls.

| ID | Check | Result |
|---|---|---|
| CF07-V01 | Completion of the input while B waits | Input closes at 40. B starts at 90. The viewer completes at 110. |
| CF07-V02 | Stop placement, including a stop after the input ends | Input stop drains accepted work. Workflow stop at 35 or 60 prevents B from starting. |
| CF07-V03 | Slot ownership | Only the current occurrence can release its slot. A waiting occurrence cannot advance the queue. |
| CF07-V04 | Cancellation, control completion and failure | Cancellation is silent. Control completion leaves the data path open. An observed control or inner error ends the workflow. |
| CF07-V05 | Closed observations | Later input, inner, stop, error and cancellation events cannot restart the occurrence. |
| CF07-V06 | Synchronous stop before source activation | A retained false value blocks the data subscription. A missed stop allows it. |
| CF07-V07 | Shared lifetime and private control | Two overlapping viewers use one upstream interval from 0 to 40. A new viewer opens a second from 60 to 75. A private stop or failure leaves the other viewer connected. |
| CF07-V08 | External work and storage | A detached viewer misses a later live value that another receives. A completed replay cache serves a second viewer after source teardown. |
| CF07-V09 | Runnable demonstration | Independently stated starts, deliveries and completions match all three runs. |
| CF07-V10 | Model compared with RxJS | All 444 generated comparisons agree on starts, viewer events and all four subscription histories. |

## What the comparisons cover

The two-request schedule is fixed. TestScheduler supplies virtual milliseconds. For each boundary we vary either a control emission or a viewer cancellation from 0 through 115 ms. We exclude 10, 30, 40, 90 and 110 ms, where the intervention would coincide with a fixture event. This gives 111 times × 2 boundaries × 2 interventions = **444 cases** inside one test.

The oracle uses the stated request durations and expected successful completion times. It never derives expected results from the tested RxJS workflow. Separate hand-written traces check silence, errors, shared generations, retained stop signals and direct cancellation. The [five model tests](../tests/lifetime.model.test.mjs) and [fifteen native tests](../tests/lifetime.native.test.mjs) make **20 CF-07 tests**.

## Reproduction and limits

```bash
npm ci --ignore-scripts
npm test
npm run example:lifetime
```

The combined run passed **67 model and 106 native tests**, including the [CF-06 late-viewer regression](CF-06-evidence.md#final-review-and-acceptance). These totals cover the seven integrated suites. The later standalone example suites are separate.

The review covers logical connection lifetimes with distinct occurrence IDs, ordered delivery and successful cleanup. Simultaneous intervention ordering, nested reentrancy, disposal exceptions, arbitrary sharing policies and physical interruption of external work require separate evidence. The serial queue model assumes a completing active inner for progress. A request that never completes can keep B waiting indefinitely.
