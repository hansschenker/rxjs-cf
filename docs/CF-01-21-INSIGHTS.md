# CF-01 to CF-21 — The most important insights into the inner workings of RxJS

*Conceptual Foundations · RxJS 7.8.2 · 24 December 2026*

We started by investigating how values flow through an Observable. We gradually discovered an entire computational model involving composition, state, time, causality, coordination, ownership and lifetime.

A workflow can complete before it connects to its data source. Another can start new work after its data source has completed. In the [Apple Conveyor](CF-15.md), two displays see the same apple at the same instant. One finishes counting and the other keeps going. To explain all three observations, we have to follow the connections as well as the values.

## 1. One insight from each of the 21 foundations

| Chapter | Conceptual foundation | Most important insight |
|---|---|---|
| [CF-01](CF-01.md) | Causality and Consistency | Values arriving together may originate from different logical changes. |
| [CF-02](CF-02.md) | Reactive Composition Algebra | Composition follows mathematical laws under explicitly defined conditions. |
| [CF-03](CF-03.md) | Global Workflow Semantics | The behavior of a workflow emerges from its elements and their connections. |
| [CF-04](CF-04.md) | Feedback and Control Theory | The consequences of earlier computations can determine future reactions. |
| [CF-05](CF-05.md) | Semantic Equivalence | Identical output values can conceal different computations. |
| [CF-06](CF-06.md) | Semantic Correctness and Verification | Correctness depends on fulfilling an independently specified intention under declared assumptions. |
| [CF-07](CF-07.md) | Reactive Lifetime Model | Activation, ownership and dependency are distinct responsibilities. |
| [CF-08](CF-08.md) | Reactive Responsibility Model | Reactive computation can be decomposed into seven areas of responsibility. |
| [CF-09](CF-09.md) | Reactive Parametricity Model | Reactive mechanisms can operate independently of the meaning of the values they transport. |
| [CF-10](CF-10.md) | Reactive Operation Model | The structure of an operation constrains its possibilities while leaving behavioral choices open. |
| [CF-11](CF-11.md) | The Five Levels of Reactive Computation | Structure, strategy, policy and parameterization shape the intended behavior. |
| [CF-12](CF-12.md) | The Discrete Mathematical Foundations of Reactive Computation | Reactive computation can be understood as a succession of discrete state transitions. |
| [CF-13](CF-13.md) | The Fundamental Dimensions of Computation | Synchrony, activation, multiplicity, concurrency and distribution are separate dimensions. |
| [CF-14](CF-14.md) | First-Class Functions and First-Class Event Sources | Pipeable operators connect Functional Programming with Reactive Programming. |
| [CF-15](CF-15.md) | The Five Dimensions of Reactive Computation | Description, Composition, Activation, Execution and Termination are complementary perspectives. At one instant a value can arrive, one subscription can end and another can begin. |
| [CF-16](CF-16.md) | RxJS Observable as a Communication Protocol | The consumer asks for each item in a pull sequence. In a push sequence the producer delivers each notification and the consumer can end its participation. |
| [CF-17](CF-17.md) | Reactive Consumption and Incrementality | A station can decide it has enough information. The workflow determines how much work that decision can still prevent. |
| [CF-18](CF-18.md) | The Fundamental Reactive Computation Model | A state transition can carry across languages while the rules for announcing state and opening connections differ. |
| [CF-19](CF-19.md) | Messages and Signals in Reactive Computation | The same click supplies a coordinate to one receiver and decides when another receiver finishes. |
| [CF-20](CF-20.md) | RxJS Operator Responsibilities | State can reach a result without the observer ever receiving it. Follow the decision that releases the result. |
| [CF-21](CF-21.md) | Functional Reactive Programming: Values, Events and Behaviors | An Event tells us when a position was selected. A Behavior describes where the ball is over time, whether it stays put or moves on a spring. |

The [original synthesis](CF-SYNTHESIS.md#acceptance-record) records acceptance of CF-01 through CF-06. [CF-07](CF-07.md) extends that foundation by asking what happens to work that has already been accepted when the input closes.

## 2. Seventeen insights across the chapters

### Insight 1 — RxJS has a static and a dynamic structure

*CF-03, CF-07, CF-13, CF-14, CF-15*

[CF-15](CF-15.md) turns our five introductory terms into questions we can ask about any part of a workflow. A single subscription can activate several inner computations over time. Each has its own ending.

| Dimension | What do we ask? |
|---|---|
| **Description** | What computation have we described? |
| **Composition** | How do the sources, transformations and control signals fit together? |
| **Activation** | Who starts the work? Who joins it? |
| **Execution** | When do values arrive, what changes and how much work is waiting? |
| **Termination** | Which subscription ends, why and what does its observer receive? |

The composed Observable describes a workflow. Subscription establishes the runtime connections needed to execute it. Higher-order operators can create and remove connections while the original pipeline description stays the same.

Consider [the packing station in CF-14](CF-14.md). With `takeUntil(merge(manual$, deadline$))`, the station waits for a press or the deadline. With `takeUntil(of(manual$, deadline$))`, the first value is the button Observable itself. Since `takeUntil` subscribes to the control first, that immediate value completes the output before the sensor connects.

> **The pipeline is static. Its execution structure can be dynamic.**

### Insight 2 — An operator can be understood as a reactive state machine

*CF-03, CF-04, CF-12*

Our ROB-SN model captures one of the most fundamental principles we have discovered.

$$
(S,E) \longrightarrow (S',A^*)
$$

| Symbol | Meaning |
|---|---|
| $S$ | Current state |
| $E$ | Incoming event |
| $S'$ | Next state |
| $A^*$ | Zero or more ordered actions |

The incoming event can be a value, an error, completion, a timer firing, an inner notification or cancellation.

The operator can remember a value in its next state. Its actions can include emitting a value, starting or cancelling an inner subscription, scheduling work or completing the output.

In [the apple counter from CF-12](CF-12.md), a rejected apple leaves the count unchanged. The packing station stays silent. The inspection log sends the unchanged count. The state transition alone cannot tell us what the observer receives.

> **Operator = State Transition + Action Policy**

Even a stateless operator fits this model using a trivial state.

### Insight 3 — Reactive computation has more than one flow

*CF-03, CF-07, CF-08*

| Relationship | Responsibility |
|---|---|
| Data flow | Transport values downstream. |
| Control flow | Govern admission, emission, timing and termination. |
| Subscription | Establish upstream connections. |
| Teardown | Release owned connections and resources. |
| Dependency | Determine which computations depend on others. |
| Ownership | Determine who is responsible for ending work. |

Consider our familiar apple conveyor.

```mermaid
flowchart TD
    A["Apple source"] --> B["Selection"]
    B --> C["Counting"]
    C --> D["Lifetime control"]
    D --> E["Display"]
    F["Stop button"] --> G["Control Observable"]
    H["Timer"] --> G
    G --> D
    E -. "Cancellation" .-> D
    D -. "Teardown" .-> C
    C -. "Teardown" .-> B
    B -. "Teardown" .-> A
```

Values travel downstream. Cancellation can propagate upstream. Control Observables can influence the workflow from the side.

The drawing assumes one unshared observation of the sensor. When two displays share a connection, one can leave while the other keeps the sensor connection active. Closing the last connection releases the resources it owns. The physical conveyor can continue running.

[CF-08](CF-08.md) organizes these design decisions into seven areas of responsibility. They are source creation, source coordination, sequence, connection, execution, distribution and lifetime.

### Insight 4 — Lifetime is a fundamental computational dimension

*CF-03, CF-07, CF-11, CF-13*

An input can complete while its consequences are still executing. Consider the [search example from CF-11](CF-11.md).

- Query A arrives at 10 ms and requires 80 ms.
- Query B arrives at 30 ms and requires 20 ms.
- The outer source completes at 40 ms.

Each search is cold and unshared. Its clock starts on inner subscription. Each emits once and immediately completes. We subscribe at zero on a virtual clock, with no errors or consumer cancellation.

| Policy | B starts | Results in delivery order | Workflow completes |
|---|---:|---|---:|
| Allow overlap · `mergeMap` | 30 ms | B at 50 ms, A at 90 ms | 90 ms |
| Queue · `concatMap` | 90 ms | A at 90 ms, B at 110 ms | 110 ms |
| Only latest · `switchMap` | 30 ms | B at 50 ms | 50 ms |
| Ignore while busy · `exhaustMap` | Never | A at 90 ms | 90 ms |

Look particularly at `concatMap`. **A new inner execution starts 50 ms after the outer source has completed.** B was already waiting when the outer source completed. A releases the slot at 90 ms and B can finally start.

This illustrates why we distinguish three questions.

- **Activation** — Who initiates an execution?
- **Ownership** — Who is responsible for releasing it?
- **Dependency** — Which other events influence its lifetime?

Completion, error and external cancellation each require their own rules. For example, if the consumer cancels the queued workflow at 35 ms, the active A subscription ends and B never starts. The cancelling consumer receives no completion notification. Compare this with [stopping only the input](CF-07.md) at the same instant. B still starts at 90 ms and the viewer receives completion at 110 ms.

### Insight 5 — Structure and behavior are complementary

*CF-02, CF-10, CF-11*

Write `O<A>` for an Observable of A. Three operations can have the same simplified type signature.

```text
O<A> × O<B> → O<[A, B]>
```

| Operator | Behavioral policy |
|---|---|
| `zip` | Combine corresponding positions. |
| `combineLatest` | Combine latest values whenever either source emits, after initialization. |
| `withLatestFrom` | Combine latest values when the primary source emits, after initialization. |

The type signature tells us which values can be connected. The behavioral policy tells us when the resulting computation produces a value.

In [the click and pointer example](CF-10.md), the word *latest* rules out pairing by position. The phrase *when I click* rules out an update triggered by pointer movement. Two questions determine the choice.

This led us to our five-level framework.

| Level | Fundamental question |
|---|---|
| Structure | What can be connected? |
| Strategy | What computation do we intend? |
| Policy | How are competing situations resolved? |
| Parameterization | Which concrete choices specialize the computation? |
| Behavior | What happens over time? |

> **Behavior = Strategy + Policy + Parameterization**

To predict an actual execution, we additionally need the input history, scheduling, subscription lifetimes and sharing configuration.

### Insight 6 — Time, causality and consistency are different concepts

*CF-01, CF-12, CF-13*

Suppose we calculate two derived values from the same input.

$$
a=2x,\qquad b=3x,\qquad c=a+b
$$

When $x$ changes from 1 to 2, we expect the total to change from 5 to 10. With two synchronous branches of one shared input and `combineLatest`, the observer can see the following sequence when the first branch updates first.

| Stage | a | b | Total |
|---|---:|---:|---:|
| Initial state | 2 | 3 | 5 |
| First branch updated | 4 | 3 | **7** |
| Second branch updated | 4 | 6 | 10 |

The intermediate result 7 combines two different revisions. Reverse the delivery order and the intermediate result becomes 8.

This reveals five distinct questions.

- **Time** — When did something happen?
- **Order** — Which notification was processed first?
- **Causality** — Which change produced this result?
- **Consistency** — Which results belong together?
- **Freshness** — Which result is still relevant?

`combineLatest` provides latest-available coordination. A requirement for same-revision consistency needs an additional design decision. For this pure synchronous example, calculating both terms from one input in a single projection keeps them together.

### Insight 7 — RxJS separates domain knowledge from reactive mechanics

*CF-08, CF-09, CF-14*

Consider the same business function, `isRipe`, in five different operators.

| Operator | Meaning assigned to its Boolean result |
|---|---|
| `map(isRipe)` | Output data |
| `filter(isRipe)` | Admission decision for one apple |
| `skipWhile(isRipe)` | The first false opens the gate for this and subsequent apples |
| `takeWhile(isRipe)` | The first false ends observation |
| `every(isRipe)` | Evidence about the entire sequence |

The business function determines whether an apple is ripe. The reactive operator determines the consequences of that decision.

Some operators depend on value relationships, such as equality in `distinctUntilChanged`. [CF-09](CF-09.md) asks which operations treat values as opaque packages, which inspect relationships and which delegate domain decisions to supplied functions.

> **The domain can change. The RxJS machine stays the same.**

### Insight 8 — Feedback comes in several fundamentally different forms

*CF-04*

| Feedback form | What comes back? | Example |
|---|---|---|
| State recurrence | Previous computational state | `scan` |
| Value expansion | Values generating further values | `expand` |
| Subscription feedback | A terminal event triggering reconnection | `retry`, `repeat` |
| Closed-loop regulation | Observed consequences influencing future decisions | Thermostat, steering |

For instance, `retry` can request another subscription after an error. The failed execution remains terminated. Previously emitted values and external effects remain part of its history.

**An Observable description can survive the termination of its execution.**

### Insight 9 — Identical output does not establish identical computation

*CF-02, CF-05, CF-06, CF-15*

This has considerable implications for our [RxJS Minimal](https://github.com/hansschenker/rxjs-minimal) and [RxJS Clean Code](https://github.com/hansschenker/rxjs-clean-code) projects.

Consider two compositions.

```typescript
source$.pipe(concatMap(project))
```

```typescript
source$.pipe(map(project), concatAll())
```

Using the search example from Insight 4, we observed the following behavior in RxJS 7.8.2.

| Observation | `concatMap` | `map` + `concatAll` |
|---|---:|---:|
| B arrives | 30 ms | 30 ms |
| `project(B)` is called | **90 ms** | **30 ms** |
| B is subscribed | 90 ms | 90 ms |
| B delivers its result | 110 ms | 110 ms |

The outputs and inner subscription intervals agree. The function invocation times differ. `concatMap` queues the incoming query. `map` calls the projection immediately and `concatAll` queues the resulting Observable. This distinction matters if the function reads changing state or starts work when called.

In [CF-15](CF-15.md), the last display leaves while apple C is being delivered. Neither version starts washing D. Yet `map(wash)` has already called `wash('D')` to describe that wash, while `concatMap(wash)` never calls it. A missing apple on the display tells us very little about what the station did.

This is why we developed four levels of observation. Each level includes the preceding ones.

| Level | What we verify |
|---|---|
| V — Values | Values, multiplicity and delivery order |
| N — Notifications | Timing, errors and completion |
| L — Lifetime | Subscription intervals and cancellation |
| E — Effects | Function invocations and observable side effects |

Causal provenance can impose additional requirements across these levels.

> **Equivalence always depends on what we choose to observe.**

[CF-06](CF-06.md) adds a further question. Do those observations satisfy the original intention? A workflow that stays silent forever can satisfy “never show a stale result” while failing “eventually show the current result.” Specify both requirements independently of the implementation.

### Insight 10 — First-class event sources complete the connection to Functional Programming

*CF-14*

| JavaScript | RxJS |
|---|---|
| First-class functions | First-class event sources |
| Function composition | Event source composition |
| Higher-order functions | Higher-order Observables |

The pipeable operator connects both worlds.

```text
Operator<A, B> = Observable<A> → Observable<B>
```

A function can be passed without being called. An Observable can be passed or emitted without being subscribed to.

**This enables us to compose reactive computations before the events they describe have occurred.**

### Insight 11 — Sharing the work and sharing the count are separate decisions

*CF-03, CF-06, CF-07, CF-11, CF-13, CF-15*

In the [CF-15 Apple Conveyor](CF-15.md), a loader supplies four IDs at 0 ms. The station washes one apple per second in order. Display A connects at 0 ms. Display B joins at 1,500 ms, after the first apple has passed. Both displays start at zero and finish after two arrivals.

**What should B count?** Apples seen since it joined, or all apples washed by the station? Both rules can use one station. Move only `share()` across the counter and watch B on the virtual clock.

| Where the counter lives | B joins at 1,500 ms | Apple B at 2,000 ms | Apple C at 3,000 ms |
|---|---:|---:|---:|
| One per display · `share()` then `scan` | 0 | 1 | 2, complete |
| One for the station · `scan` then `share()` | 0 | 2 | 3, complete |

Why does the second row start at zero? Each display still has its own `startWith(0)` and `take(3)`. The initial zero counts as the first reading. Default `share()` delivers future values without replaying the station's earlier count of 1. Showing the current total immediately would require a separate decision about replay and the initial reading.

Now pause the first run at **2,000 ms**. Display A receives 2 and completes. Display B receives 1 and keeps the station connected. The wash of C starts. We have just observed **execution, termination and activation** at the same virtual instant. At 3,000 ms the last display leaves, the station disconnects and D stays unwashed.

Three chapters help us explain that instant from different angles.

| Chapter | Question | Answer on the conveyor |
|---|---|---|
| [CF-11 · Five levels](CF-11.md) | Which policy fits a single washing place? | Queue the IDs and start the next wash when the place is free. |
| [CF-13 · Dimensions of computation](CF-13.md) | How much work is active, and who shares it? | One wash can serve two displays. A limit of one active wash still allows a growing queue. |
| [CF-15 · Five dimensions of reactive computation](CF-15.md) | Whose execution continues when A finishes? | Display B stays connected, so the station can start washing C. |

> **A shared station washes each apple once. A private counter remembers only the apples its display has seen.**

To verify the chosen rule, predict B's readings before selecting the operators. Then check which washes actually started. The [CF-15 tests](../examples/CF-15.test.mjs) check both. The [code review exercise](CF-15.md#code-review-exercise) applies the same method to a different intention. When request 2 fails, can we prove that requests 3 and 4 never started?

### Insight 12 — A single workflow can both pull and push

*CF-07, CF-13, CF-15, CF-16*

A user types `rx`. The search app reacts to an external event, then asks its internal index for matching suggestions. Is this an interactive or a reactive computation?

[CF-16](CF-16.md) asks us to follow one exchange at a time. Suppose the index returns a JavaScript generator and the app uses `from(matches)` to feed the display.

| Exchange | Who initiates the next delivery? | Computation |
|---|---|---|
| Keyboard input reaches the app | The browser delivers an input event to the listening app. | Reactive · push |
| The app reads its index | The adapter calls `iterator.next()` for each match. | Interactive · pull |
| The display receives a suggestion | The adapter sends each match to the display with `observer.next(match)`. | Reactive · push |

The last two exchanges both happen inside the app. They can even happen before `subscribe()` returns. [CF-13](CF-13.md) separates the question of who initiates delivery from the question of when it happens.

Now let the display accept only the first suggestion. In the [CF-16 tests](../examples/CF-16.test.mjs), `take(1)` completes the display’s subscription and closes the generator before the adapter requests a second value. A decision on the push side changes how far the pull side advances.

> **At the application boundary, ask what triggered the work. At each connection, ask who initiates the next delivery.**

### Insight 13 — How far does an early stop travel?

*CF-03, CF-05, CF-07, CF-15, CF-16, CF-17*

In Insight 12 the display accepts one suggestion and the generator closes. Can we conclude that any display accepting one value saves its producer the remaining work?

In [CF-17](CF-17.md#the-scheduling-experiment), a clerk reads the crate sizes 1 through 100 from a packing list. The display asks for the first running total. Deliver it asynchronously. Each experiment uses a fresh, private synchronous reader.

| Where do we decide to stop? | Display receives | Entries read |
|---|---|---:|
| After scheduling delivery · `scan → observeOn(asyncScheduler) → take(1)` | 1, then completion | 100 |
| Before scheduling delivery · `scan → take(1) → observeOn(asyncScheduler)` | 1, then completion | 1 |

In the first workflow, the reader finishes the list before the first scheduled delivery. In the second, the reader learns that it can stop before reaching entry 2. Either way, the display gets its answer after `subscribe()` returns. The [executable checks](../examples/CF-17.test.mjs) observe both ends of the exchange.

[CF-05](CF-05.md) asks what we choose to observe. [CF-07](CF-07.md) asks whose work can be cancelled. [CF-17](CF-17.md#four-questions) adds the question of **when enough information is available to make that decision**. A running sum can answer on the first entry. A grand total requires proof that the list has ended.

> **Frugality is a local operator property. The amount of work saved is a global workflow property.**

### Insight 14 — When does zero count as a reading?

*CF-05, CF-07, CF-11, CF-12, CF-15, CF-17, CF-18*

A packing clerk starts at zero and adds two crates containing 2 and 3 apples. What does a display receive if it accepts just the first number?

[CF-18](CF-18.md#the-seeded-scan-experiment) follows the same state transition across three languages. In RxJS and Rx.NET the first update is 2. In RxJava the seeded `Observable.scan` announces 0 before the first update. We can ask RxJS to announce 0 as well. Now compare the connections.

| How the display gets its first zero | What the display sees | Did the reader connect? | Crates delivered |
|---|---|---|---:|
| RxJava announces the seed during the subscription handshake. | 0 and completion | Yes | 0 |
| RxJS announces zero with `startWith(0)` before subscribing to the counter. | 0 and completion | No | 0 |

Both readers deliver zero crates. Only one connection opens. This takes the question in [Insight 13](#insight-13--how-far-does-an-early-stop-travel) one step further. A decision can prevent a reader from starting at all.

What if we actually need the first **measured** total? An empty crate is a valid reading of zero. A rule that rejects every zero would lose that reading. Specify which event makes the answer valid, then [check the outputs and the reader's lifetime](CF-18.md#did-the-reader-start).

> **A starting value and a measured value can be numerically equal. Their causes tell us which one answers the question.**

### Insight 15 — One click can carry a Message and act as a Signal

*CF-07, CF-09, CF-14, CF-16, CF-17, CF-19*

A technician records where the clerk pressed a button. An apple counter uses the same press to close a batch. Change the coordinate and the technician records a different number. Move the press past the next crate and the counter reports a different total.

[CF-19](CF-19.md#four-actions-at-25-ms) keeps the time fixed and changes the communication. Sending `false` closes the batch at 5. Completing the control without a value lets the total reach 12. The first event tells `takeUntil` to finish. The second tells it the control has finished.

When the counter disconnects, the technician can still record the next click. To explain the outcome we need the [protocol](CF-16.md#the-communication-protocol), the operator's rule for each input and the [lifetime](CF-07.md) of each connection.

The [two inspections](CF-19.md#one-completion-two-responsibilities) reveal another overlap. A reports its count at 10 ms and finishes at 20 ms. Its completion is a Lifecycle Signal for A and a Control Signal for `concatMap`. B can now start. The display stays connected for B's count.

> **Messages communicate what flows through a reactive computation. Signals coordinate how that computation behaves.**

### Insight 16 — Who receives completion?

*CF-03, CF-07, CF-08, CF-17, CF-18, CF-19, CF-20*

Two counters each add 2 and 3. At 25 ms a clerk presses Finish. Both displays close and both readers disconnect. Only one display shows 5. Which observation distinguishes the workflows?

| Order | Who receives completion from `takeUntil`? | What reaches the display? |
|---|---|---|
| `takeUntil(stop$)` then `reduce(sum, 0)` | The accumulator | 5, then completion |
| `reduce(sum, 0)` then `takeUntil(stop$)` | The display | Completion alone |

The accumulator has enough information in both cases. Its emission policy requires completion. In the second workflow the accumulator loses its connection before it can publish the result. [CF-20](CF-20.md#which-receiver-gets-completion) follows this decision through four endings. Try [the same question with a partial Batch](CF-20.md#does-an-unfinished-batch-count).

> **Classify an operator by the decision it makes. Classify an event by what its receiver does with it.**

### Insight 17 — Which position does the display remember?

*CF-01, CF-07, CF-10, CF-14, CF-15, CF-19, CF-20, CF-21*

At 3 ms a click selects A. At 5 ms the mouse moves to B. A second display connects at 6 ms. Three observations can all be true at that instant.

| Question | Answer at 6 ms |
|---|---|
| Where was the mouse last seen? | B |
| Where is the ball? | A |
| Who receives a notification now? | Only the new display, which receives A. |

[CF-10](CF-10.md#3-from-structure-to-behavior) established which input triggers a selection. [CF-21](CF-21.md#the-ball-at-6-ms) asks what remains true after it. The mouse report supplies a candidate. A click commits a selection. Replay gives a newcomer the latest selection. Each decision answers a different question.

Disconnect the last display before the clicks end. With reference counting enabled, this example releases both input connections and its remembered values. [Experiment 3](CF-21.md#6-verification) shows what survives when the display returns.

Now attach the ball to the pointer [with a spring](CF-21.md#follow-mouse-on-spring-motion). Keep the pointer still. Every frame supplies another interval over which acceleration changes velocity and velocity changes position. After one undamped cycle the ball is back where it started. Its position has returned to the original value, but the distance it has travelled has grown.

> **HOLD remembers the latest value. INTEGRAL remembers the accumulated effect of a value over time.**

Suppose a recorder needs the ball’s position and a car needs its own position. Give the recorder the same held Observable as the display. Give the car the same [velocity-to-position transformation](CF-21.md#two-ways-to-compose) with its own input. The first decision shares a running calculation. The second reuses a rule with fresh state.

[Serial composition](CF-21.md#serial-composition) connects the integral to the held position. [Parallel composition](CF-21.md#parallel-composition) lets the car and ball advance independently. If a display needs one pair of positions, it must also choose which observations belong together.

What if the viewer chooses one player at a time? [CF-15](CF-15.md#order-and-structure) distinguishes the order of a connection from the structure of the workflow. In [CF-21](CF-21.md#static-descriptions-and-dynamic-branches), both displays emit numbers. One keeps listening to both players. The other changes its subscription when the viewer changes players. With a current position available on connection, the two displays can show identical numbers while using different connections.

Can a display at A tell us how often the user selected A? [The five property-based experiments](CF-21.md#five-typescript-experiments-with-generated-histories) connect [CF-06’s verification question](CF-06.md#4-what-must-be-verified) to the ball. One report followed by two clicks reveals a lost selection. To see it, we have to count the deliveries.

> **Functional Programming makes functions first-class values. Functional Reactive Programming makes change over time a first-class value.**

## 3. What we have ultimately discovered

The twenty-one foundations connect the original intention to both construction and independent verification. A running workflow can activate more work. We can check which subscriptions began and ended alongside the values they delivered.

```mermaid
flowchart TD
    A["Business intention"] --> B["Reactive responsibilities"]
    B --> C["Structure and relationships"]
    C --> D["Strategy, policy and parameters"]
    D --> E["Composed Observable description"]
    E --> F["Subscription and activation"]
    F --> G["Connected state machines"]
    G -->|"Next wash or retry"| F
    H["Values, time and control events"] --> G
    G --> I["Observable behavior"]
    G --> K["Termination and teardown"]
    F -. "Observed starts" .-> J["Independent verification"]
    I --> J
    K --> J
    A -. "Expected behavior" .-> J
```

This also explains why our research is valuable for the [RxJS Construction Engine](https://github.com/hansschenker/rxjs-cse). We are developing a systematic method for travelling in both directions.

| Analysis | Construction |
|---|---|
| Start with an operator | Start with an intention |
| Discover its behavior | Specify the wanted behavior |
| Identify its policies | Select the required policies |
| Reveal its mechanisms | Compose the required mechanisms |
| Explain its execution | Verify its execution |

## 4. Overall conclusion

Our [MIN-01 through MIN-17 research](https://github.com/hansschenker/rxjs-minimal) revealed the fundamental **mechanisms** of RxJS.

Our CF-01 through CF-21 research revealed the fundamental **principles governing those mechanisms**.

Together, they allow us to formulate a deeper description of RxJS.

> **RxJS is a functional, declarative language for describing and composing reactive computations. Subscription establishes a dynamic system of cooperating state machines, governed by explicit and implicit policies of time, coordination, sharing, execution and lifetime.**

And in the spirit of the paradox we discovered during our RxJS Minimal research, we can draw a second observation from our Conceptual Foundations series.

> **We started by asking how values move through RxJS. We discovered that understanding RxJS requires understanding what starts, what changes, what remembers, what interacts, what stops and who is responsible for it all.**

---

Research direction by Hans Schenker. Synthesis developed with [ChatGPT](https://chatgpt.com/) (OpenAI) as AI co-author.

[Conceptual Foundations index](../README.md) · [CF-12 and CF-13 executable examples](../examples/CF-12-13.test.mjs) · [CF-14 executable examples](../examples/CF-14.test.mjs) · [CF-15 Apple Conveyor](../examples/CF-15.mjs) · [CF-15 verification tests](../examples/CF-15.test.mjs) · [CF-16 verification tests](../examples/CF-16.test.mjs) · [CF-17 demonstration](../examples/CF-17.mjs) · [CF-17 verification tests](../examples/CF-17.test.mjs) · [CF-18 demonstration](../examples/CF-18.mjs) · [CF-18 verification tests](../examples/CF-18.test.mjs) · [CF-19 demonstration](../examples/CF-19.mjs) · [CF-19 verification tests](../examples/CF-19.test.mjs) · [CF-20 TypeScript experiments](../examples/CF-20.test.mts) · [CF-21 chosen histories](../examples/CF-21.test.mts) · [CF-21 generated histories](../examples/CF-21.quickcheck.test.mts)
