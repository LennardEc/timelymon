# Report: Applying "Speeding up timely dataflow by 100x" to timelymon

## TL;DR

The article's 100x win comes from a single change: telling operators that
have *no pending capability-bearing work* to stop being woken up every time a
frontier (the "clock") advances. In timely this is the `FrontierInterest`
scheduling mode, with the new middle option `IfCapability` sitting between the
old `Never` and `Always`.

**The key finding for us: that exact feature already ships in the timely
version timelymon pins (`timely = "0.29.0"`), but timelymon never uses it.**
Every operator timelymon builds currently defaults to `FrontierInterest::Always`,
which is precisely the slow path the article is fixing. This makes timelymon a
strong candidate for the same class of speedup, with no dependency bump
required.

- Enum lives at `timely-0.29.0/src/progress/operate.rs:68` — variants `Never`,
  `IfCapability`, `Always`.
- Builder default is `Always` (`builder_raw.rs:115` pushes `Always` per input).
- Setter is `set_notify_for(input, FrontierInterest)` on both
  `builder_raw.rs:89` and `builder_rc.rs:52`.
- timelymon call sites: `grep -rn "set_notify_for\|FrontierInterest" src`
  returns nothing — we are 100% on the `Always` default today.

## What the article actually says

Conventional stream processors (Flink) move progress information operator-to-
operator, so a graph with ~1,000,000 operators does ~1,000,000 units of work on
*every* tick — even when nothing happened. Timely instead lets the *system*
track time via timestamp capabilities, so in principle dormant operators need
not be visited at all.

The remaining cost was scheduling: timely still woke every operator on each
frontier change to let it *check* whether it cared. The fix adds a third
opt-in level of interest:

| Mode | Meaning | Article's example operators |
|------|---------|------------------------------|
| `Never` | Never scheduled due to time; only on data/explicit activation | `INPUT`, `FILTER` |
| `IfCapability` | Scheduled on time advance **only while it holds a capability** | `ARRANGE`, `REGION` |
| `Always` | Always scheduled on time advance | `PROBE` |

Result in their benchmark: ~350 ms/tick → ~4 ms/tick (~100x), with the gap
growing as the number of dormant operators grows. The mental model: *do zero
work when nothing happens, near-unit work when one thing happens.*

## Why this maps almost 1:1 onto timelymon

timelymon compiles an MFOTL formula into a timely dataflow graph — roughly one
operator per sub-formula / relational step
(`src/dataflow_constructor/dataflow_constructor.rs`). A realistic policy
expands into many operators, and at any given instant most of them are dormant
(no new tuples for that sub-formula). That is exactly the article's "1,000
dataflows, most idle" regime, just driven by formula size instead of dataflow
count.

Two structural facts make the parallel tight:

1. **A dedicated time/clock stream is broadcast to nearly every temporal
   operator.** `dataflow_constructor.rs` calls `self.time_stream.clone().broadcast()`
   at **24 sites** (lines 428–913). Broadcast means every worker delivers each
   time advance to every temporal operator. With all operators on
   `Always`, each clock tick schedules *all* of them, whether or not they have
   work — this is timelymon's version of the article's "tell all 1,000,000
   operators" cost.

2. **timelymon's operators already split cleanly into the article's
   categories**, which is what makes `IfCapability` safe to adopt:

   - **`ARRANGE`-like (use `IfCapability`)** — the temporal operators that
     hold capabilities while accumulating, then release on time advance. These
     use `FrontierNotificator` plus timelymon's own capability bookkeeping:
     `src/building_blocks/progress_data_structures/minimal_capability_retainer.rs`
     (`MinimalCapabilityRetainer` — literally tracks the single lowest
     capability held) and `frontiered_notificator_with_state.rs`
     (`NotificatorWithMemory`). Found across
     `src/operators/future_temporal/future_operators.rs`,
     `src/operators/past_temporal/...`,
     `src/operators/relational/relational_operators.rs` (joins/anti-joins that
     buffer until a timepoint elapses), and
     `src/operators/aggregation/aggregation.rs`. These *only* need the clock
     while they are holding a capability — the textbook `IfCapability` case.

   - **`FILTER`-like (could use `Never` on data inputs)** — stateless
     relational steps that transform data and hold no capability: filters,
     projections, constant/map steps, and the pass-through "True Stream"
     (`dataflow_constructor.rs:119`). These never need time-based scheduling.

   - **`PROBE`-like (stays `Always`)** — the sink / output confirmation path
     (`sink_costume`, `src/operators/source/`), which genuinely must observe
     every advance to report progress. Leave as-is.

The encouraging detail: `MinimalCapabilityRetainer` shows timelymon already
reasons in terms of "the lowest capability I currently hold." That is the same
signal `IfCapability` keys off, so the operators already have the state needed
to behave correctly under the new mode.

## Concrete opportunities, in priority order

1. **Switch the broadcast clock input of every temporal operator from
   `Always` to `IfCapability`.** This is the direct analogue of the article's
   change and likely the biggest win. After building each temporal operator
   (the `OperatorBuilder`-based templates in
   `src/operators/operator_templates/*.rs`, and the `.unary`/`.binary` calls in
   the operator modules), call `set_notify_for(time_input_index,
   FrontierInterest::IfCapability)`. A dormant `ONCE`/`EVENTUALLY`/join with no
   buffered tuples then stops being scheduled on idle ticks.

2. **Set stateless relational operators' data path to `Never` for the clock
   input** where they hold no capability (filters, projections, maps, the True
   Stream). They will still run on data arrival; they just stop waking on time.

3. **Measure the broadcast fan-out itself.** With 24 broadcast sites and one
   broadcast per temporal operator, the clock is a heavy fan-out. Even with
   `IfCapability`, confirm via timely logging that idle operators are no longer
   scheduled; if the broadcast channel delivery itself dominates, consider
   whether some operators can share a clock or avoid broadcast under a single
   worker.

## Why this is low-risk for timelymon

- **No version change.** The feature is in the pinned `0.29.0`; this is purely
  additive `set_notify_for` calls.
- **Semantics-preserving.** `IfCapability` still delivers every advance that
  matters while a capability is held — it only skips ticks where the operator
  provably has nothing to flush. Correctness of the monitor's verdicts is
  unaffected; only scheduling frequency changes.
- **The article's two caveats are mostly N/A here.** (a) Their `REGION`
  acknowledgement-deferral subtlety doesn't apply — timelymon doesn't use
  timely regions/scopes for this. (b) Their `ARRANGE` "shared across dataflows
  must stay `Always`" caveat maps to timelymon's `LET`/shared-stream reuse
  (`src/operators/let_stream/let_stream.rs`): a stream re-imported elsewhere may
  need to keep mirroring time, so audit `let`-bound and shared sub-formulas
  before downgrading them, and keep those on `Always`.

## Expected payoff

timelymon's whole operating regime is the article's "open-loop, mostly idle"
one: in online monitoring, events arrive at the world's rate and most
sub-formulas are quiet between relevant events. Removing the per-tick
"schedule every operator to let it discover it has no work" cost should:

- cut idle/steady-state CPU roughly in proportion to the fraction of dormant
  operators (large for big formulas), and
- lower end-to-end verdict latency, since the same virtuous cycle applies —
  faster ticks mean less buffered per tick, enabling still-faster ticks until
  fixed overheads dominate.

The bigger and more selective the monitored formula, the larger the expected
gap — exactly as the article's "make the 999 arbitrarily large" point predicts.

## Suggested next step (a cheap experiment)

Pick one hot temporal operator (e.g. the `ONCE`/past template or a buffering
join), add `set_notify_for(<clock input idx>, FrontierInterest::IfCapability)`
right after its `OperatorBuilder` inputs are declared, and benchmark a
selective formula on an existing dataset (e.g.
`data/RV24/Linear/Linear_*.csv`) against `main`. If steady-state per-step time
drops, roll the change across the temporal templates and re-run the RV24
evaluation harness.

---

# Implementation log & follow-up findings

## What was implemented

1. **`FrontierInterest::IfCapability` on the clock input of the four temporal
   templates** ([past_operators_template.rs](src/operators/operator_templates/past_operators_template.rs),
   [future_operators_template.rs](src/operators/operator_templates/future_operators_template.rs)).
   Covers all past/future operators plus the merged relational operators and
   multi-temporal operator that route through these templates.

2. **`FrontierInterest::Never` on the genuinely stateless clock/data consumers**,
   via a new `unary_with_notify` helper
   ([general_operators_template.rs](src/operators/operator_templates/general_operators_template.rs)):
   the True / Fixed-value / False constant streams
   ([dataflow_constructor.rs](src/dataflow_constructor/dataflow_constructor.rs)),
   `Let base` ([let_stream.rs](src/operators/let_stream/let_stream.rs)), and the
   mode-0 `Propagate` sink ([support_operators.rs](src/operators/support/support_operators.rs)).
   These hold no capability and emit via the input's capability, so `Never` is
   the correct expression of intent.

Both verified semantically identical to baseline (per-timepoint valuation sets)
on `data/Linear/50K50TS.csv` with `((ONCE[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY[0,7] C(c,d))`.

## Critical finding: the flag change alone does not yield the speedup

The temporal operators do **not** match the article's `ARRANGE` capability
discipline. Every one of the ~25 operator constructions
(`grep -rn "let mut cap = Some(" src/operators`) holds a single long-lived
output capability:

```rust
let mut cap = Some(capability);                 // acquired at construction
// each tick: cap.downgrade(&TimePoint(frontier))
// dropped ONLY when input frontiers reach Top (end of stream):
if [&time_frontier, &lhs_frontier].iter().all(|f| ...Top...) { cap = None; }
```

All ~27 `cap = None` sites are gated solely on `Top` (end-of-stream); none are
state-based. **Mid-stream the operator always holds a capability, so
`IfCapability` is behaviorally equivalent to `Always` for these operators** —
the flag is necessary but not sufficient.

### Why `cap` is held persistently

It is the fallback emission capability for results produced by *time
advancement alone* (e.g. a sliding `ONCE`/`SINCE` window yielding new
satisfactions without new input tuples). The emit path uses `minimal_beta_cap`
(built from the incoming data capabilities seen *that tick*) when available, and
otherwise falls back to the persistent `cap` via
`MinimalCapabilityRetainer::get_capability()` — which `.unwrap()`s. If `cap`
were dropped and a tick produced results purely from time advancing (empty
`minimal_beta_cap`), this would panic. So `cap` is genuinely load-bearing
whenever buffered state (`alphas`/`betas`/`obs_seq`) can still yield output.

## The real unlock (proposed, not yet implemented)

Release `cap` precisely when the operator has no state that could produce future
output — `alphas`/`betas` empty, `results` empty, `notificator` empty,
`obs_seq` cleaned — and re-mint it from an incoming `time.delayed(..)`
capability when data resumes. Only then does a *dormant* subformula stop
holding a capability, letting `IfCapability` skip its idle ticks — the article's
dormant-operator case. (The `FrontierNotificator` already holds capabilities
only while notifications pend, so the incremental work is making the persistent
`cap` equally conditional.)

### Risks
- The `get_capability().unwrap()` fallback panics if `cap` is `None` and no data
  arrived that tick; any release logic must guarantee `results` is non-empty
  only when a capability source exists.
- Re-acquiring a capability at the correct delayed time when data resumes,
  without losing the ability to emit at a timepoint ≥ frontier.
- Releasing a capability advances the operator's output frontier; must only do
  so when there is truly no pending output, or downstream progress/verdicts
  could be wrong.
- 25 operator variants share the pattern — each needs its own change + the
  semantic diff test.

### Recommended path
1. Prototype on one high-frequency operator (`once`/`since_finite`), reusing
   `MinimalCapabilityRetainer` as the lowest-needed-capability tracker: at end
   of tick, drop `cap` iff all state containers are empty; on data arrival with
   `cap == None`, promote the incoming minimal capability into the slot.
2. Validate with (a) the semantic diff harness already used here, and (b) a
   **mostly-idle** benchmark (many subformulas, sparse events) — the active 50K
   dataset will not reveal idle-tick savings.
3. Only after that validates, roll out to the remaining 24 sites incrementally.
