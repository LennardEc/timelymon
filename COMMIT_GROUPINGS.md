# Commit groupings: separating the classical fixes from the prefix-free feature

Prepared 2026-07-29 against commit `5988c5fe` ("Save"). Nothing here has been staged or
committed; every command below is for you to run.

## 0. FIRST: `5988c5fe` does not compile

The commit added the module declarations but not the module files:

    src/operators/mod.rs                              + pub mod prefix_free;
    src/building_blocks/progress_data_structures/mod.rs  + pub mod elapsed_set;

Both target files are UNTRACKED, so they were not included. Verified by checking the commit out
into a clean worktree and running `cargo check`:

    error[E0583]: file not found for module `elapsed_set`
    error[E0583]: file not found for module `prefix_free`
    error: could not compile `timelymon` (lib) due to 3 previous errors

They are not ignored (`git check-ignore` finds no rule); they were simply never `git add`ed, which
is the usual IDE default of committing tracked modifications only. Two files fix it:

```bash
git add src/operators/prefix_free/mod.rs src/building_blocks/progress_data_structures/elapsed_set.rs
```

then amend `5988c5fe` or add a follow-up commit. Do this before any branching, because every
grouping below assumes a tree that builds.

Also worth knowing, though it predates this work: **`data/` has never been tracked** (`git ls-files
data/` is empty) and is not ignored. So the regression fixtures the gates depend on
(`data/Regression/*.{csv,sig}`, `data/OpenBugs/*`, `data/Linear/*`) exist only on this machine. A
fresh clone can build but cannot run `tools/regression_replays.sh`, `baseline.py`, or the soak.
That is a separate decision (fixture size vs reproducibility) and I have not acted on it.

## 1. What is actually separable

Of the 1007 insertions in `5988c5fe`, the classical fixes are ~58 lines in three files with no
dependency on the prefix-free work, plus ~30 lines in a fourth that does have one.

### Group A — classical crash fixes, fully portable (~58 lines, 3 files)

Bug 14: `extract_ts(...).unwrap()` on a timestamp that is not yet known, reachable on ordinary
out-of-order input. Verified to contain zero references to `ElapsedSet`, `prefix_free` or any pf
type, so these cherry-pick onto `development` untouched.

    src/operators/data_structures/overlap_free_sequences/past_once/overlap_free_sequence.rs   (32)
    src/operators/data_structures/overlap_free_partial_sequences/past_since/variant_0_b.rs    (13)
    src/operators/data_structures/overlap_free_partial_sequences/past_neg_since/variant_0_b.rs (13)

Suggested message:

    fix: do not unwrap an unresolved timestamp in the past-once/since clean-up

    extract_ts returns None for a time-point whose timestamp has not been
    learned yet, which is routine on out-of-order input; three clean-up sites
    unwrapped it and aborted the worker. Replaced with let-else/match that
    stops the sweep instead.

### Group B — classical fix with one dependency (~30 lines + 326)

    src/operators/future_temporal/future_operators.rs   (30)

This is Finding 15 (the classical `neg_until` emitting duplicate verdicts for an unbounded
interval) plus the neg-operator expiry agenda. It uses `ElapsedSet::take_new`, so it carries a
dependency on `src/building_blocks/progress_data_structures/elapsed_set.rs`.

That dependency is benign: `elapsed_set.rs` is a standalone interval-set utility with no reference
to `prefix_free` or to anything else in the feature (verified: zero matches). It stands on its own
merits as a building block. So Group B is two files, or one file if you would rather rewrite the
dedup against a plain `BTreeSet<usize>` and keep `elapsed_set.rs` with the feature.

    src/building_blocks/progress_data_structures/elapsed_set.rs   (326, new)
    src/building_blocks/progress_data_structures/mod.rs           (+1 declaration)

Suggested message:

    fix: dedup neg_until verdict ranges per tuple

    An unbounded UNTIL re-derives absence positions that an earlier witness
    already certified, and nothing filtered what had been sent, so the same
    (tp, tuple) was emitted twice. MFOTL verdicts are a set per time-point and
    union/joins have no downstream dedup. Adds a per-tuple emitted-range filter
    at both emission sites.

### Group C — inert enabling edits (~12 lines, 3 files)

Needed only if the feature or the parser change lands; harmless but pointless on their own.

    src/operators/relational/relational_operators.rs  (2)  visibility: fn -> pub(crate) fn
    src/tools/count_ahead.rs                          (6)  exhaustive match on Segment::Elapsed
    src/dataflow_constructor/.../dataflow_constructor_test.rs (3)

`count_ahead.rs` only compiles against the new `Segment::Elapsed` variant, so it belongs with the
feature, not with `development`.

### Group D — the prefix-free feature (everything else, ~900 lines + 4427 new)

    src/bin/main.rs                                   (412)  SourceGuard, ELAPSED handling, flag
    src/dataflow_constructor/dataflow_constructor.rs  (349)  7 flag-gated arms, control stream
    src/parser/csv_parser.rs                          (147)  ELAPSED grammar + Segment variant
    src/bin/verify.rs                                 (106)  harness flag
    src/types.rs                                      (11)   the prefix_free option
    src/lib.rs, src/operators/mod.rs                  (2)    module declarations
    src/operators/prefix_free/mod.rs                  (4101, new, UNTRACKED)

Verified contained: all seven constructor arms sit behind
`options.get_prefix_free() && self.control_stream.is_some()`, and the only edits to classical files
outside the flag are the inert ones in Group C. The classical path is unchanged when the flag is
off.

Note `csv_parser.rs` in this commit is entirely ELAPSED/Segment work: the malformed-input crash fix
(`apply_signature_to_fact` returning `Result`) is NOT here, it landed in an earlier commit. So the
parser hunks need no splitting.

## 2. Mechanics

The work is one commit, so extraction means replaying paths rather than splitting hunks. Group A is
path-disjoint from everything else, which makes it easy:

```bash
git checkout -b fix/unresolved-ts-unwrap development
git checkout 5988c5fe -- src/operators/data_structures/overlap_free_sequences/past_once/overlap_free_sequence.rs src/operators/data_structures/overlap_free_partial_sequences/past_since/variant_0_b.rs src/operators/data_structures/overlap_free_partial_sequences/past_neg_since/variant_0_b.rs
```

Then Group B on top of, or independent of, that branch:

```bash
git checkout -b fix/neg-until-duplicate-verdicts development
git checkout 5988c5fe -- src/operators/future_temporal/future_operators.rs src/building_blocks/progress_data_structures/mod.rs
git add src/building_blocks/progress_data_structures/elapsed_set.rs
```

`mod.rs` carries both declarations, so on a Group-B-only branch drop the `pub mod prefix_free;`
line by hand; it is one line.

Gate each branch before pushing: `cargo test --release` for A, and for B additionally the
`neg-until-duplicate-verdicts` replay in `tools/regression_replays.sh`, which is the check that
pins the fix. Both need `data/` present, per section 0.

## 3. What I would not bother splitting

Groups C and D are not independently meaningful. Keep them as the feature commit. The value of the
split is entirely in A and B: those are defects in the shipped default path, they are small, they
have no flag protecting them, and they should not wait on a decision about the progress design.
