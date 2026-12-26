# RxJS — Conceptual Foundations (CF)

> From understanding reactive elements to understanding complete reactive systems.

**Target:** RxJS 7.8.2 · **Established:** 2026-12-12  
**Original scope complete.** All six foundations were accepted within their declared scopes. The [final review](docs/CF-06-evidence.md#final-review-and-acceptance) closed CF-01 through CF-06 on 21 December 2026. [CF-07](docs/CF-07.md) is the first accepted extension.

## CF-01 to CF-29 at a glance

[The most important insights into the inner workings of RxJS](docs/CF-01-21-INSIGHTS.md) summarizes **21 foundations** and draws **17 insights** across the series. The [seventeenth insight](docs/CF-01-21-INSIGHTS.md#insight-17--which-position-does-the-display-remember) asks how a display can receive A when the mouse is at B.

The [sixteenth insight](docs/CF-01-21-INSIGHTS.md#insight-16--who-receives-completion) follows two counters that both reach 5. Why does only one display receive the total?

The [fifteenth insight](docs/CF-01-21-INSIGHTS.md#insight-15--one-click-can-carry-a-message-and-act-as-a-signal) follows a single click. How can it report a coordinate and finish a batch of apples?

The [fourteenth insight](docs/CF-01-21-INSIGHTS.md#insight-14--when-does-zero-count-as-a-reading) asks why two displays can each receive zero and finish when only one reader has connected.

The [thirteenth insight](docs/CF-01-21-INSIGHTS.md#insight-13--how-far-does-an-early-stop-travel) asks why two displays can each receive a single value while their readers send 1 and 100 entries respectively.

The [twelfth insight](docs/CF-01-21-INSIGHTS.md#insight-12--a-single-workflow-can-both-pull-and-push) follows a search app as it reacts to a keystroke, pulls matches from a local index and pushes suggestions to a display. The [eleventh insight](docs/CF-01-21-INSIGHTS.md#insight-11--sharing-the-work-and-sharing-the-count-are-separate-decisions) follows two displays that see the same apple at the same instant. How can one show 2 and the other show 1?

Hans Schenker directed the research. [ChatGPT](https://chatgpt.com/) (OpenAI) contributed as AI co-author of this synthesis.

[CF-15](docs/CF-15.md) follows one Apple Conveyor across several subscriptions. Compare one washing place with two, then try the [code review exercise](docs/CF-15.md#code-review-exercise). Why can a workflow report success when its second request should have stopped it?

[Order and structure](docs/CF-15.md#order-and-structure) asks what flows through a connection and which computations can change. Start with [three everyday examples of static structure](docs/CF-15.md#three-everyday-uses-of-static-structure). Then [switch the player on a display](docs/CF-21.md#static-descriptions-and-dynamic-branches). Can two displays show identical numbers while listening to different sources?

[Policies as Explicit Decisions](docs/CF-15.md#5-policies-as-explicit-decisions) follows a Live Search query while it waits for silence and while its request runs. How can the very signal that stops input start a search?

[CF-16 · RxJS Observable as a Communication Protocol](docs/CF-16.md) asks who initiates the next exchange and who can end it. If a request takes 200 ms and another arrives after 50 ms, [how long do they overlap](docs/CF-16.md#does-concurrency-imply-time)?

In [the Whispering Game](docs/CF-16.md#the-whispering-game), the baker orders twelve rolls. How do twelve trolls end up looking for work? Follow one Whisperer as both Receiver and Sender.

[CF-17 · Reactive Consumption and Incrementality](docs/CF-17.md) follows a clerk reading a list of apple crates. When is a running total already an answer? Compare [greedy and frugal consumption](docs/CF-17.md#greedy-and-frugal), then move one scheduling step and [count the entries read](docs/CF-17.md#the-scheduling-experiment).

What can still happen after an input completes? Compare [nine frugal operators](docs/CF-17.md#nine-frugal-operators) and [nine responsibilities of the completion signal](docs/CF-17.md#nine-responsibilities-of-the-complete-signal). In the [combination experiment](docs/CF-17.md#the-combination-experiment), A finishes at 20 ms. Why does `zip` finish at 30 ms while `combineLatest` continues until 50 ms?

[Running and final aggregation](docs/CF-17.md#running-and-final-aggregation) follows three readings through `scan`, `reduce`, `count`, `min`, `max` and `toArray`. See [when the source supplies completion](docs/CF-17.md#when-creation-functions-complete), then [move `takeUntil` across the accumulator](docs/CF-17.md#the-takeuntil-experiment). Why do both displays complete at 40 ms while only one receives the total?

[CF-18 · The Fundamental Reactive Computation Model](docs/CF-18.md) asks what carries across programming languages. Follow [three abstractions](docs/CF-18.md#three-fundamental-abstractions) and [ten principles](docs/CF-18.md#ten-fundamental-principles) through a packing station. [Compare the same running total](docs/CF-18.md#the-seeded-scan-experiment) in RxJS, Rx.NET and RxJava. When does a starting value count as the first reading?

[CF-19 · Messages and Signals in Reactive Computation](docs/CF-19.md) asks what a receiver uses from a notification. Compare [four actions at 25 ms](docs/CF-19.md#four-actions-at-25-ms). Why does sending `false` finish the total while completing the control lets the counter keep counting?

[The Three Responsibilities of Reactive Communication](docs/CF-19.md#the-three-responsibilities-of-reactive-communication) distinguish Data Messages, Control Signals and Lifecycle Signals. Compare [six origins of Control Signals](docs/CF-19.md#origins-of-control-signals) with [13 control decisions](docs/CF-19.md#what-can-act-as-a-control-signal), then follow [two inspections through `concatMap`](docs/CF-19.md#one-completion-two-responsibilities). What starts B after the reader has already finished?

[CF-20 · RxJS Operator Responsibilities](docs/CF-20.md) uses [eight questions](docs/CF-20.md#eight-questions-for-choosing-an-operator) to navigate 42 Toolbox intentions. Follow a reading as a Data Message, a Control Signal or both. [Move a sharing boundary](docs/CF-20.md#who-owns-the-running-total) and predict whether a late observer will see 5, 3 or an immediate replay of 2.

[CF-21 · Functional Reactive Programming: Values, Events and Behaviors](docs/CF-21.md) follows Gergely Patai’s [video](https://www.youtube.com/watch?v=_BICQhz6tkM) and [slides](https://github.com/cobbpg/frp-intro/blob/gh-pages/index.html). Pause [the ball at 6 ms](docs/CF-21.md#the-ball-at-6-ms). Which position will a new display receive? Compare [`snapshot` and `hold`](docs/CF-21.md#snapshot-and-hold-in-rxjs) with [`integral`](docs/CF-21.md#integral-in-rxjs) in the [interactive Toolbox](https://github.com/hansschenker/rxjs-operator-toolbox#frp-combinators). Release [the ball on a spring](docs/CF-21.md#follow-mouse-on-spring-motion) and see why it keeps moving after the mouse stops. [What can two observations tell us about the motion between them?](docs/CF-21.md#continuous-time-behaviors-and-event-streams) Then see [how two pure calculations can give an inconsistent pair](docs/CF-21.md#one-reading-two-consequences).

[CF-22 · The Functional Reactive Engine and its World](docs/CF-22.md) begins with World → Input → Logic → Output → World. Compare [Create Engine and Connect Engine](docs/CF-22.md#create-engine-and-connect-engine), then follow internal state feedback and feedback through the environment. [Seven checks](examples/CF-22.test.mjs) replay one World without the original adapters.

[CF-23 · Reactive Computation](docs/CF-23.md) connects [LINQ and Rx.NET](docs/CF-23.md#the-linq-and-rxnet-heritage) with [Behaviors and event occurrences](docs/CF-23.md#behaviors-and-event-occurrences). Delete the `x` from `Rx`. [Why might the search still run?](docs/CF-23.md#which-edits-count-as-activity) Change the order of two operators and [check the result](examples/CF-23.test.mjs).

[CF-24 · The Topology of Reactive Computation](docs/CF-24.md) introduces a [two-level teaching model](docs/CF-24.md#two-level-teaching-model). Follow one search through **Line, Branch and Loop**. Add **Split and Join** to see [how identical displays can hide three or six requests](docs/CF-24.md#can-identical-displays-hide-different-work). [Follow the page links with `expand`](docs/CF-24.md#pagination-with-expand) and decide [who keeps page two alive](docs/CF-24.md#who-owns-page-two).

[CF-25 · Time, Motion and State in Reactive Computation](docs/CF-25.md) asks what survives a change of plan. [Redirect a train](docs/CF-25.md#1--redirect), [release the accelerator between frames](docs/CF-25.md#2--coast) and [watch five position reports turn into two gauge readings](docs/CF-25.md#3--monitor). [Download the offline Motion Lab](https://github.com/hansschenker/rxjs-cf/raw/refs/heads/main/examples/CF-25.html) to change the inputs and step through each event.

[CF-26 · Concurrency, Backpressure and Distribution in Reactive Computation](docs/CF-26.md) compares [a CSP handoff](docs/CF-26.md#backpressure) with two RxJS workflows. [Queue](docs/CF-26.md#1--queue) and [Pace](docs/CF-26.md#2--pace) finish three tickets at identical times. Where is C while A prints? In [Share](docs/CF-26.md#3--share), two displays agree even when the printer runs twice.

[CF-27 · Communication, Computation and Composition in RxJS](docs/CF-27.md) follows [four apples through three stations](docs/CF-27.md#the-apple-conveyor). Why does the display change just three times? Compare [a refused handoff in CSP](docs/CF-27.md#the-process-algebra-of-csp) with a rejected weight in RxJS, then predict [what a second display will see](docs/CF-27.md#who-owns-the-total).

[CF-28 · The Algebra of Reactive Computation](docs/CF-28.md) asks which changes a surrounding workflow can detect. The desk shows A at 30 ms either way. [Why does Hall sometimes get B?](docs/CF-28.md#3--which-ticket-does-hall-receive) Compare [ten conditional laws](docs/CF-28.md#ten-conditional-laws) and test [when a ticket label can move across a batch boundary](docs/CF-28.md#4--where-does-the-index-start-again).

[CF-29 · Continuations and Reactive Computation](docs/CF-29.md) asks who receives ticket A when Desk and Hall are both waiting. [Reverse their requests](docs/CF-29.md#the-two-consumer-experiment), replace an explicit continuation with a generator and compare one channel with one shared RxJS execution. [What does the Continuation Monad compose?](docs/CF-29.md#the-continuation-monad)

On the [Apple Conveyor](docs/CF-29.md#the-apple-conveyor-experiment), why does `map` connect first when `filter` sees each weight first? Compare [`pipe()` with continuation composition](docs/CF-29.md#where-is-the-continuation-in-pipe) and follow [composition, activation and execution](docs/CF-29.md#three-phases-of-reactive-computation) along the same line.

## Mission

Consolidate the conceptual foundations required by the [RxJS Construction Engine](https://github.com/hansschenker/rxjs-cse). Conceptual completeness means reviewed acceptance within a declared scope, not a universal proof, completed operator inventory or completed runtime implementation.

**Intuition → Specification → Verification.** See [ADR-011](https://github.com/hansschenker/rxjs-cse-plan#adr-011--completion-of-the-conceptual-foundations).

| ID | Foundation | State |
|---|---|---|
| CF-01 | [Causality and Consistency](docs/CF-01.md) | Accepted (scoped model and native checks passed) |
| CF-02 | [Reactive Composition Algebra](docs/CF-02.md) | Accepted (scoped model and native checks passed) |
| CF-03 | [Global Workflow Semantics](docs/CF-03.md) | Accepted (scoped model and native checks passed) |
| CF-04 | [Feedback and Control Theory](docs/CF-04.md) | Accepted (scoped model and native checks passed) |
| CF-05 | [Semantic Equivalence](docs/CF-05.md) | Accepted (scoped model and native checks passed) |
| CF-06 | [Semantic Correctness and Verification](docs/CF-06.md) | [Accepted within scope](docs/CF-06-evidence.md#final-review-and-acceptance) after a late-viewer check |

Each milestone requires terminology, scope, assumptions, semantic contract, examples and counterexamples, verification obligations, CSE implications, provenance, limitations and explicit review. CF complements OP and RIL/CSE, not replacing M01–M09 or existing authoritative models.

## Extensions beyond the original six foundations

**[CF-07 — The Reactive Lifetime Model](docs/CF-07.md)** · Accepted within scope on 21 December 2026.

A request arrives at 30 ms. At 35 ms the viewer says “Stop.” Can the request still start at 90 ms? Compare three lifetimes by following activation, ownership and dependency. Run `npm run example:lifetime` for the three traces.

[Reference contract](docs/CF-07-contract.json) · [Lifetime machine](src/lifetime.ts) · [RxJS realization](src/lifetime.native.ts) · [Example](examples/CF-07.mjs) · [Verification and review](docs/CF-07-evidence.md)

### Proposals awaiting review

- **CF-08 — [Reactive Responsibility Model (RRM)](docs/CF-08.md)** — proposed conceptual foundation; guiding principle preserved: *Decompose by responsibility. Connect by relationship. Construct by composition.* The seven areas of reactive responsibility support intention-driven operator discovery. This proposal does not change the original six-milestone verification and acceptance status.

- **CF-09 — [Reactive Parametricity Model (RPM)](docs/CF-09.md)** — proposed conceptual foundation for opaque payloads, delegated domain logic and guarded behavioral laws. Independent verification pending; original closure scope unchanged. See [RxJS Parametricity](https://github.com/hansschenker/rxjs-parametericity).

- **CF-10 — [Reactive Operation Model (ROM)](docs/CF-10.md)** — proposed conceptual foundation for reactive arity, stream nesting and type signatures. A click-and-pointer trace shows how trigger and memory policies distinguish structurally compatible operations. Independent verification pending. See [The Algebra of Reactive Operations](https://github.com/hansschenker/rxjs-algebra-of-operations).

- **CF-11 — [The Five Levels of Reactive Computation](docs/CF-11.md)** — proposed conceptual foundation connecting structure, strategy, policy, parameterization and behavior. One search example compares four policies through expected values, subscription lifetimes and completion times. Independent review and native verification pending.

- **CF-12 — [The Discrete Mathematical Foundations of Reactive Computation](docs/CF-12.md)** — Two apple counters agree on every total but send different messages. Follow the readings through a graph, a recurrence and a set of temporal requirements. Proposed, independent review pending.

- **CF-13 — [The Fundamental Dimensions of Computation](docs/CF-13.md)** — Ten questions about how a computation runs. Compare Erik Meijer’s matrix with the RxJS guide, then predict which apple arrives first and when a fourth trip can start. Proposed, independent review pending.

- **CF-14 — [First-Class Functions and First-Class Event Sources — Where Functional Programming meets Reactive Programming](docs/CF-14.md)** — Give a packing station a function that selects apples and a source that tells it when to stop. Why does one way of combining a button and a timer prevent the sensor from starting? Proposed, independent review pending.

- **CF-15 — [The Five Dimensions of Reactive Computation](docs/CF-15.md)** — Follow Description, Composition, Activation, Execution and Termination through the Apple Conveyor. Two displays see the same apple at the same instant. Why does one show 2 and finish while the other shows 1 and keeps counting? Proposed, independent review pending.

- **CF-16 — [RxJS Observable as a Communication Protocol](docs/CF-16.md)** — Compare interactive and reactive computation, examine Erik Meijer’s statement about time and concurrency, and test why closing a search can release or discard a pending query. Proposed, independent review pending.

- **CF-17 — [Reactive Consumption and Incrementality](docs/CF-17.md)** — How much must a station receive and remember? When can it emit and when can it stop? Compare early decisions with the work they save across a workflow. Proposed, independent review pending.

- **CF-18 — [The Fundamental Reactive Computation Model](docs/CF-18.md)** — What stays the same when a workflow moves between languages? Compare state transitions, emissions and reader lifetimes for two crates of apples. Proposed, independent review pending.

- **CF-19 — [Messages and Signals in Reactive Computation](docs/CF-19.md)** — What information does a Message carry? Which decision does a Signal trigger? Follow a shared click through two receivers and compare completion, failure and cancellation at a packing station. Proposed, independent review pending.

- **CF-20 — [RxJS Operator Responsibilities](docs/CF-20.md)** — Which decision does an operator make? Which event activates it? Compare iteration, transformation, selection, accumulation, segmentation, coordination, emission and distribution. Proposed, independent review pending.

- **CF-21 — [Functional Reactive Programming: Values, Events and Behaviors](docs/CF-21.md)** — How does a click become a position that remains visible between clicks? Compare holding a selection with integrating velocity as a spring pulls the ball toward the pointer. Proposed, independent review pending.

- **CF-22 — [The Functional Reactive Engine and its World](docs/CF-22.md)** — Distinguish Input, Logic and Output, then separate creating the Engine from connecting it. Compare the state loop with the World loop. Proposed, independent review pending.

- **CF-23 — [Reactive Computation](docs/CF-23.md)** — What should we compute, when should we act and which events drive each step? Compare value computation with temporal coordination in a search box. Proposed, independent review pending.

- **CF-24 — [The Topology of Reactive Computation](docs/CF-24.md)** — Trace five structures in one workflow. Follow a page through a feedback Loop, replace an active Branch and see which views share the work. Proposed, independent review pending.

- **CF-25 — [Time, Motion and State in Reactive Computation](docs/CF-25.md)** — Compare a new destination with a new acceleration. Decide what a Branch can cancel, which state must survive and how two views share a source. Proposed, independent review pending.

- **CF-26 — [Concurrency, Backpressure and Distribution in Reactive Computation](docs/CF-26.md)** — Separate the limit on active Branches from the pace of reading and the distribution of results. Proposed, independent review pending.

- **CF-27 — [Communication, Computation and Composition in RxJS](docs/CF-27.md)** — Trace a message across connections, group two operators into one and decide which displays share a running total. Proposed, independent review pending.

- **CF-28 — [The Algebra of Reactive Computation](docs/CF-28.md)** — Use CSP to explore composition, equivalence, transformation and refinement. Test which observations a replacement preserves and find contexts that reveal a difference. Proposed, independent review pending.

- **CF-29 — [Continuations and Reactive Computation](docs/CF-29.md)** — Separate the remaining work from the rule that lets a participant proceed. Follow one ticket through two pending takes and two shared observers. Proposed, independent review pending.

Run the [nine CF-12 and CF-13 examples](examples/CF-12-13.test.mjs) with `node --test examples/CF-12-13.test.mjs` after `npm ci`. These RxJS 7.8.2 checks are separate from the original six-milestone suite.

Run the [seven CF-14 examples](examples/CF-14.test.mjs) with `node --test examples/CF-14.test.mjs` after `npm ci`. The tests track predicate calls, deliveries and subscription lifetimes.

After `npm ci`, run the [CF-15 Apple Conveyor](examples/CF-15.mjs) with `node examples/CF-15.mjs`. Run the [19 verification tests](examples/CF-15.test.mjs) with `node --test examples/CF-15.test.mjs` to check sharing, capacity, cancellation, order and structure, and the three request workflows.

Run the [Live Search demonstration](examples/CF-15-Live-Search.mjs) with `node examples/CF-15-Live-Search.mjs`. The [18 Live Search tests](examples/CF-15-Live-Search.test.mjs) check which requests start, which finish and what the view receives. Run all 37 CF-15 tests together with the following command.

```bash
node --test examples/CF-15.test.mjs examples/CF-15-Live-Search.test.mjs
```

The [16 CF-16 checks](examples/CF-16.test.mjs) cover pull and push, teardown, sharing, Live Search and the [Whispering Game](examples/CF-16-Whispering-Game.mjs). The [latency demonstration](examples/CF-16-Latency.mjs) shows admission, response and overlap for four policies on one virtual timeline. After `npm ci`, run the checks and both examples from the repository root.

```bash
node --test examples/CF-16.test.mjs
node examples/CF-16-Whispering-Game.mjs
node examples/CF-16-Latency.mjs
```

After `npm ci`, compare eight [CF-17 consumption workflows](examples/CF-17.mjs) and eight [combinations of the same two live sources](examples/CF-17-Combinations.mjs). The [aggregation experiment](examples/CF-17-Aggregation.mjs) places the same stop signal before and after six operators. Run all 68 checks across [consumption](examples/CF-17.test.mjs), [combination and completion](examples/CF-17-Combinations.test.mjs) and [aggregation](examples/CF-17-Aggregation.test.mjs).

```bash
node examples/CF-17.mjs
node examples/CF-17-Combinations.mjs
node examples/CF-17-Aggregation.mjs
node --test examples/CF-17.test.mjs examples/CF-17-Combinations.test.mjs examples/CF-17-Aggregation.test.mjs
```

After `npm ci`, run the [CF-18 display experiment](examples/CF-18.mjs) and [12 checks](examples/CF-18.test.mjs). The chapter also includes [standalone Rx.NET and RxJava examples](docs/CF-18.md#repeat-the-cross-language-checks).

```bash
node examples/CF-18.mjs
node --test examples/CF-18.test.mjs
```

After `npm ci`, run the [CF-19 experiments](examples/CF-19.mjs) and [16 checks](examples/CF-19.test.mjs). Compare the display's output with the lifetimes of the reader, control and inspection connections.

```bash
node examples/CF-19.mjs
node --test examples/CF-19.test.mjs
```

After `npm ci`, run [five CF-20 TypeScript experiments](examples/CF-20.test.mts) as 16 named checks. The command compiles the examples in strict mode and runs them on RxJS 7.8.2. Open the [interactive timeline](examples/CF-20.html) locally to replay the four endings at 25 ms.

```bash
npm run test:cf20
```

After `npm ci`, run all 24 CF-21 checks. [Experiments 1–13](examples/CF-21.test.mts) start with 19 checks on chosen histories. Compare `snapshot` with `sample` on repeated clicks, move `startWith` across replay, vary the duration of a velocity sample or follow one cycle of a spring with a fixed target.

What can two displays share? Compare [reactive values and Transformers](docs/CF-21.md#two-ways-to-compose). Build a position calculation with [serial composition](docs/CF-21.md#serial-composition), then use it for a ball and a car in [parallel](docs/CF-21.md#parallel-composition). Predict which ball position `zip` and `combineLatest` pair with the car at 4 ms. In [experiment 12](docs/CF-21.md#order-and-structure), check what a display receives at 3 ms when the viewer switches players.

[QuickCheck-style property-based testing and invariants](docs/CF-21.md#quickcheck-style-property-based-testing-and-invariants) ask whether the same rules hold across many histories. [Experiments 14–18](examples/CF-21.quickcheck.test.mts) add five checks with fast-check 4.3.0. Three compare 1,000 generated cases each against the specification. Two look for a lost selection and a mixed pair, then replay the counterexamples. Both can hide behind a correct final value.

```bash
npm run test:cf21
```

After `npm ci`, run the seven [CF-22 checks](examples/CF-22.test.mjs) to compare recorded inputs, private and shared connections, and teardown.

```bash
node --test examples/CF-22.test.mjs
```

After `npm ci`, run the thirteen [CF-23 checks](examples/CF-23.test.mjs) to compare held values, edit timing, operator order and cancellation on a virtual clock.

```bash
node --test examples/CF-23.test.mjs
```

After `npm ci`, run the twelve [CF-24 checks](examples/CF-24.test.mts), including 100 generated page chains. Replay the [pagination example](examples/CF-24.mts) with two views on one virtual clock.

```bash
npm run test:cf24
node dist-native/CF-24.mjs
```

Open the [CF-25 Motion Lab](examples/CF-25.html) locally in a browser. It works offline. After `npm ci`, run [16 checks](examples/CF-25.test.mts), including 100 generated release times and observation schedules. Then replay the [three experiments](examples/CF-25.demo.mts) with the same [RxJS 7.8.2 workflows](examples/CF-25.mts).

```bash
npm run test:cf25
npm run demo:cf25
```

After `npm ci`, run the [three CF-26 experiments](examples/CF-26.demo.mts) on a virtual clock, then verify the [typed workflows](examples/CF-26.mts) with [12 checks](examples/CF-26.test.mts), including 100 generated print schedules.

```bash
npm run demo:cf26
npm run test:cf26
```

After `npm ci`, follow the [Apple Conveyor](docs/CF-27-conveyor.svg) in [three runs](examples/CF-27.demo.mts). Move `share()` across `scan` in the [CF-27 workflows](examples/CF-27.mts) and compare the results with [14 checks](examples/CF-27.test.mts), including 100 generated batches.

```bash
npm run demo:cf27
npm run test:cf27
```

After `npm ci`, run the [four CF-28 experiments](examples/CF-28.demo.mts) on a virtual clock. Compare [the reader and both displays](docs/CF-28-sharing.svg), then run the [13 checks](examples/CF-28.test.mts) on the [typed workflows](examples/CF-28.mts), including 225 pairs of batches and 25 combinations of `take` counts.

```bash
npm run demo:cf28
npm run test:cf28
```

After `npm ci --ignore-scripts`, run the [CF-29 demo](examples/CF-29.demo.mts) to compare [the two consumers](docs/CF-29-handoff.svg) and follow [the Apple Conveyor](docs/CF-29-conveyor.svg). The [channel example](examples/CF-29.mts) uses js-csp 1.0.1. The [conveyor](examples/CF-29.conveyor.mts) records operator application, connection and delivery in RxJS 7.8.2. The [22 checks](examples/CF-29.test.mts) include the continuation laws, both request orders, the three phases, early termination, cancellation and failure.

```bash
npm run demo:cf29
npm run test:cf29
```

## CF-01 artifacts

- [Conceptual specification](docs/CF-01.md)
- [Evidence and limitations](docs/CF-01-evidence.md)
- [Candidate machine-readable policy contract](docs/CF-01-contract.json)
- [Pure reference model](src/consistency.ts) and [model tests](tests/model.test.mjs)
- [RxJS realization witnesses](src/rxjs-examples.ts) and [native tests](tests/native.test.mjs)

## CF-02 artifacts

- [Conceptual specification](docs/CF-02.md)
- [Machine-readable law and guard crosswalk](docs/CF-02-contract.json)
- [Typed composition and law assessment](src/composition.ts), [type constraints](src/composition.types.ts)
- [Reference model tests](tests/composition.model.test.mjs), [native regressions](tests/composition.native.test.mjs)
- [Evidence and limitations](docs/CF-02-evidence.md)

## CF-03 artifacts

- [Conceptual specification](docs/CF-03.md)
- [Machine-readable execution contract](docs/CF-03-contract.json)
- [Global workflow reference model](src/workflow.ts), [native realization](src/workflow.native.ts)
- [Model and resource-ledger tests](tests/workflow.model.test.mjs), [native RxJS witnesses](tests/workflow.native.test.mjs)
- [Evidence and limitations](docs/CF-03-evidence.md)

## CF-04 artifacts

- [Conceptual specification](docs/CF-04.md)
- [Machine-readable feedback contract](docs/CF-04-contract.json)
- [Pure regulation and subscription-feedback models](src/feedback.ts), [native realizations](src/feedback.native.ts)
- [Model tests and resource ledger](tests/feedback.model.test.mjs), [native RxJS witnesses](tests/feedback.native.test.mjs)
- [Evidence and limitations](docs/CF-04-evidence.md)

## CF-05 artifacts

- [Conceptual specification](docs/CF-05.md)
- [Machine-readable observation contract](docs/CF-05-contract.json)
- [Pure trace projection and comparison](src/equivalence.ts)
- [Model and finite-set tests](tests/equivalence.model.test.mjs), [native RxJS witnesses](tests/equivalence.native.test.mjs)
- [Evidence and limitations](docs/CF-05-evidence.md)

## CF-06 artifacts

- [Conceptual specification](docs/CF-06.md)
- [Machine-readable correctness contract](docs/CF-06-contract.json)
- [Finite obligation verifier](src/correctness.ts)
- [Independent verification suite](examples/CF-06-suite.json), [illustrative traceability crosswalk](examples/CF-06-traceability.json)
- [Model tests](tests/correctness.model.test.mjs), [native RxJS witnesses](tests/correctness.native.test.mjs)
- [Evidence and limitations](docs/CF-06-evidence.md)

## Series synthesis and closure

[Conceptual Foundations synthesis](docs/CF-SYNTHESIS.md) — all six responsibilities, agreed scope, closure criteria, handoff to CSE and limitations. The [acceptance record](docs/CF-SYNTHESIS.md#acceptance-record) covers the six conceptual contracts. CSE integration is a separate decision.

## Verification

With Node 22+ and TypeScript 5.8.3 installed, `npm run test:model` needs no RxJS dependency. For native verification, run `npm ci`, then `npm run test:native`. Run the CF-01 through CF-07 suites with `npm test`, the CF-12 through CF-19 and CF-22 through CF-23 examples with `node --test examples/*.test.mjs` and the CF-20, CF-21, CF-24, CF-25, CF-26, CF-27, CF-28 and CF-29 TypeScript experiments with `npm run test:cf20`, `npm run test:cf21`, `npm run test:cf24`, `npm run test:cf25`, `npm run test:cf26`, `npm run test:cf27`, `npm run test:cf28` and `npm run test:cf29`. Dependencies are pinned in package.json and package-lock.json. The CI workflow runs the original six suites and CF-07. The [CF-06 acceptance run](https://github.com/hansschenker/rxjs-cf/actions/runs/50765991623) passed 153 tests. Adding the [20 CF-07 tests](docs/CF-07-evidence.md) brings the combined suite to 173. See each evidence report for the verified revision and scope. The original CF-01 run is [here](https://github.com/hansschenker/rxjs-cf/actions/runs/48948471237); the [CF-01/CF-02 combined run](https://github.com/hansschenker/rxjs-cf/actions/runs/48949410116) passed all 54 named tests; the [CF-01–CF-03 combined run](https://github.com/hansschenker/rxjs-cf/actions/runs/48950567461) passed all 82 named tests; the [CF-01–CF-04 combined run](https://github.com/hansschenker/rxjs-cf/actions/runs/48952539335) passed all 106 named tests; the [CF-01–CF-05 combined run](https://github.com/hansschenker/rxjs-cf/actions/runs/48954772046) passed all 130 named tests; the [CF-01–CF-06 combined run](https://github.com/hansschenker/rxjs-cf/actions/runs/48958802433) passed all 152 named tests.

## Related repositories

- [RxJS Knowledge Web](https://github.com/hansschenker/rxjs-knowledge-web) — central navigation hub.
- [RxJS CSE Plan](https://github.com/hansschenker/rxjs-cse-plan) — roadmap and architecture decisions.
- [RxJS CSE](https://github.com/hansschenker/rxjs-cse) — implementation.
- [Flapjax study](https://github.com/hansschenker/rxjs-inspired/blob/main/research/flapjax-2009.md) — historical research.
- [RxJS First Principles](https://github.com/hansschenker/rxjs-from-first-principles), [Formal Way](https://github.com/hansschenker/rxjs-formal-way), [Topology and Policy](https://github.com/hansschenker/rxjs-topology-policy).

Project direction: Hans Schenker. Architecture, synthesis and documentation developed with ChatGPT (GPT-6.2, OpenAI) as AI co-author and contributor.
