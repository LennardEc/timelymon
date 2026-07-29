# Bug 12 investigation checklist — neg_until multi-worker teardown wedge

Status: **OPEN, mitigated** (`test_neg_until_property3` is `#[ignore]`d and pinned
to 1 worker; the parallel suite is stable 513/0). Not fixed. This file is the
hand-off for a focused debugging session; it is written so you can act without
re-deriving the history.

## What is known (do not re-derive)

- **Symptom:** a worker wedges at 0% CPU forever at teardown. Thread sample of a
  caught wedge: main thread in the libtest harness; the test thread in
  `WorkerGuards::drop -> Thread::join`; ONE timely worker (`work-0`) parked in
  `Worker::step_or_park`; the OTHER worker (`work-1`) has already EXITED. A
  survivor waits forever on a departed peer.
- **No panic.** rc is not 134/101; the worker-panic->abort hook (Bug 8) cannot
  convert it into a crash. So it is NOT Bug 8's panic-wedge class.
- **Interleaving race, not a bad permutation.** With `TIMELYMON_NUPROG=1` the
  sweep index at wedge time was logged: 2409 / 4220 / 6783 / 48513 / 91361 /
  112942 / 224601, and one run completed all 518,400. Order-independent.
- **Needs parallel contention.** A STANDALONE full-sweep hunt (3× 518,400 inst
  @2 workers) produced 0 wedges, but the DEFAULT parallel `cargo test` (many
  `timely::execute` instances contending) deadlocked 40+ min. `--test-threads=1`
  passes clean. Reproduce ONLY under the same contention (a full parallel run),
  never standalone.
- **Interval type modulates the rate.** Sibling `test_neg_until_property` runs
  the SAME 518,400-inst sweep with a FINITE interval and never wedged (3/3).
  `property3` with `[0,*)` wedged 7/8 at mean ~70k. Flipping ONLY property3's
  interval to `[0,5]` moved the wedge to ~404k (~6× rarer, not immune). So the
  infinite arm's `no_gap` veto is a strong AGGRAVATOR, not the sole cause.
- **The EOS capability drop exists** (`future_operators.rs` ~2645): when all
  three input frontiers reach Top the closure sets `cap = None`. The wedge is
  NOT "cap is never dropped" — it is that this line is **never reached** on the
  survivor, because timely stops re-scheduling the operator after the peer
  exits, so the activation that would drop the cap never runs.
- **The `no_gap` veto** (`future_operators.rs` ~2609-2627, infinite arm): if any
  key reports `has_gap == None`, `min_gap = None` and NO downgrade happens; the
  capability stays pinned low. This is correctness-necessary (a premature
  downgrade would strand future betas), so do NOT simply delete it.

## Instrumentation already in the tree

- `TIMELYMON_NUCAP=1` — logs `[NUCAP-STUCK <worker>] cap=… alphas=…` when all
  inputs are drained but the capability is still held (`future_operators.rs`
  ~2658). This is the direct wedge witness.
- `TIMELYMON_NUPROG=1` — logs the sweep index (in the test harness).

## Reproduce (checklist)

- [ ] Un-`#[ignore]` `test_neg_until_property3` and un-pin its worker count back
      to `NUM_WORKERS` (=2) in `neg_until_test.rs` (see the comment there; it is
      currently forced to `1`). Keep this change local — do NOT commit it.
- [ ] Run the FULL suite in parallel (default threads), NOT the single test:
      `cargo test --lib 2>&1 | tee /tmp/bug12.log`. The wedge needs the other
      tests' `timely::execute` instances contending.
- [ ] In another shell, once CPU drops to ~0 and stays there for >60s, capture:
      `ps -Ao pid,%cpu,state,command | grep ooomonitor` (confirm a test binary
      at 0% CPU), then `sample <pid> 5 -file /tmp/bug12.sample` (macOS) or
      `gstack`/`eu-stack` on Linux. Confirm the three-thread signature above.
- [ ] Re-run with `TIMELYMON_NUCAP=1 TIMELYMON_NUPROG=1 cargo test --lib -- \
      --nocapture 2>&1 | tee /tmp/bug12.nucap.log` and grep `NUCAP-STUCK`.

## Diagnostic experiments (ordered; each says what it proves)

1. [ ] **Confirm the survivor holds a capability at wedge time.** Expect a
       `NUCAP-STUCK work-0` line whose `cap=Some(TimePoint(k))` with `k` well
       below Top. Proves: the survivor's frontier is pinned by its own retained
       capability, not by input. If cap is `None` here, the hypothesis is wrong
       and the wedge is purely in timely's progress exchange — jump to (5).
2. [ ] **Was the veto active?** Add a one-line eprintln in the infinite arm when
       `no_gap == true` at an activation where inputs are drained. If it fires on
       the stuck worker, the veto is what pinned `cap`. Proves: fixing the veto's
       EOS behavior would unblock this instance.
3. [ ] **Does the survivor get any activation after the peer exits?** Add a
       per-activation counter + worker id log. If `work-0` stops being activated
       right after `work-1`'s last activation, the cap-drop code is simply never
       reached. Proves: the fix must make the downgrade happen EAGERLY (before
       the final activation) OR make timely re-schedule at teardown.
4. [ ] **Is `has_gap` returning `None` spuriously at the drained frontier?**
       Log `frontier_tp`, each key's `has_gap(frontier_tp)`, and `alphas.len()`.
       If keys report `no_gap` even though no future beta can arrive (inputs
       drained), the veto is being applied where it is no longer needed. Proves:
       an EOS-aware veto relaxation is both safe and sufficient.
5. [ ] **Isolate timely vs operator.** Build a minimal 2-worker dataflow with a
       hand-written operator that (a) always downgrades vs (b) holds a cap under
       a veto, feed a drained stream, and see which wedges at teardown. Proves
       whether the bug is intrinsic to holding a cap past drain (operator's
       responsibility) or a timely 0-progress teardown gap.

## Candidate fixes (ordered by safety; verify each per the protocol below)

- [ ] **F1 (preferred): EOS-aware veto relaxation.** In the infinite arm, when
      the relevant input frontier is EMPTY/at Top (no future beta can arrive),
      bypass the `no_gap` veto and downgrade `cap` to the frontier (or drop it).
      Rationale: the veto guards against stranding FUTURE betas; once inputs are
      drained there are none, so the guard is vacuous. This keeps the veto for
      the live case (correctness) and only changes the drained case. This is the
      direct analogue of the LETPAST-deadlock fix (reset the retained capability
      at EOS, see the ledger's "LETPAST … multi-worker DEADLOCK" section).
- [ ] **F2: eager downgrade to the min over pending-beta positions.** Instead of
      vetoing entirely on `no_gap`, downgrade to `min(pending beta tp)` (the
      lowest position that could still emit), so the capability tracks real
      pending work rather than being pinned. Needs care: must never move past a
      tp that can still emit. Cross-check against the neg_until agenda's
      `min_tp()` (it already tracks the earliest pending subscriber).
- [ ] **F3 (last resort, timely-level): drop the capability when the operator
      observes all inputs empty even without a fresh notification** — e.g. keep a
      `FrontierNotificator` armed so the operator is guaranteed one activation
      after drain. Higher risk; only if F1/F2 prove insufficient.

Do NOT delete the veto outright, and do NOT downgrade to `max` gap (that is the
already-fixed T5 bug — must be `min`).

## Verification protocol (a fix is NOT proven until all pass)

- [ ] **Wedge gone under contention:** the reproduce recipe above, 20+ full
      parallel `cargo test --lib` runs with property3 un-ignored/un-pinned to 2
      workers, 0 wedges (was ~7/8 for the raw sweep; the suite deadlocked 40+ min).
      Also a direct hammer: the 518,400-inst sweep @2 workers ×5, 0 wedges.
- [ ] **No verdicts lost:** neg_until VeriMon differential across finite AND
      unbounded windows (`[0,3]`,`[0,7]`,`[1,5]`,`[2,9]`,`[0,*)`,`[3,*)`),
      4 input orderings, w1+w4 — must stay verdict-identical (reuse the grid in
      the scratchpad `negu_grid.sh`, currently 96/96).
- [ ] **No regression:** full lib suite 513/0, `baseline.py` 30/30,
      `tools/regression_replays.sh` all ok (incl. the multi-worker hammers).
- [ ] Only after all green: re-pin property3 appropriately (or keep it as a
      standing 2-worker hammer if the fix holds), update the ledger, remove the
      env-gated probes if no longer needed.

## Why this was not fixed in-session

The reproduction is probabilistic and requires the full parallel-suite
contention (40+ min to wedge), so a speculative change to the correctness-
critical `no_gap` veto could not be verified within a session without risking a
silent verdict regression. F1 is the recommended starting point.
