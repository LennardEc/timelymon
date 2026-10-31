//! Verdicts must not depend on how many workers produced them.
//!
//! The regression these pin: a past `ONCE [0,b]` whose alpha reached the
//! operator BEFORE the matching broadcast time event. The two are separate
//! edges, so at one worker they arrive together and at several they need not.
//! An alpha that lands first records only its own tp and relies on a later time
//! event to grow it; when two such runs then merged, the merged run adopted the
//! EARLIEST source tp, which put it below every later time event's relevant
//! window, so it was never selected again and the reach of the LATER alpha was
//! never emitted. See the grouping of pending extensions,
//! `runs::fold::group_extensions`, and its rules in `runs::rules`.
//!
//! The trace is deliberately SPARSE in time points. With a time point at every
//! tp, a run grows one tp at a time and swallows its neighbour through
//! `runs::fold::extend_run`, which keeps the correct end of the merge; the
//! defective merge only runs when a single time event hands two non-adjacent
//! runs the same reach at once.
#[cfg(test)]
mod tests {
    use crate::parser::formula_parser::parse_formula_fact;
    use crate::types::TDataTime::TimePoint;
    use crate::types::{default_options, flatten_transmission_ranges, TDataTime};
    use crate::{create_dataflow, parse_formula, Formula};
    use std::collections::BTreeSet;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::UnorderedInput;
    use timely::dataflow::operators::{Capture, Probe};

    /// (tp, ts, facts at that time point)
    type Round = (usize, usize, Vec<String>);
    /// (rendered valuation, time point)
    type Verdicts = BTreeSet<(String, usize)>;

    /// How the two input edges are driven relative to each other.
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Feed {
        /// Time event and data for a tp in the same round, as one worker sees them.
        Together,
        /// Every alpha first, every time event after: the separation that more
        /// workers can produce, made deterministic.
        DataThenTime,
        /// Alphas run N rounds ahead of their own time events, so the operator
        /// is activated on data it has no timestamp for yet. This is what an
        /// exchange introduces once there is more than one worker, held fixed
        /// instead of raced for.
        DataLeads(usize),
        /// Every alpha first, then time events from the HIGHEST tp DOWN.
        ///
        /// The other feeds all deliver time events in ascending tp order. A past
        /// operator grows UPWARD, so under them its runs grow one time event at a
        /// time and merge incrementally -- but a future operator grows DOWNWARD,
        /// against the arrival order, so its whole window is already known when
        /// each alpha lands and the merge path never runs at all. Descending time
        /// is what makes a FUTURE run grow a step at a time.
        DataThenTimeDescending,
    }

    fn run(policy: &str, rounds: &[Round], workers: usize, feed: Feed) -> Verdicts {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        let policy_owned = policy.to_string();
        let rounds_owned = rounds.to_vec();

        timely::execute(crate::progress::timely_config(workers), move |worker| {
            let send = send.lock().unwrap().clone();
            let rounds = &rounds_owned;
            let parsed: Vec<Vec<Formula>> = rounds
                .iter()
                .map(|(_, _, facts)| facts.iter().map(|f| parse_formula_fact(f)).collect())
                .collect();

            let (mut input, cap, mut time_input, time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy_owned),
                        stream,
                        time_stream,
                        default_options(),
                    );
                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (input, input_cap, time_input, time_cap, probe)
                });

            let leader = worker.index() == 0;
            macro_rules! give_data {
                ($round:expr) => {
                    if let Some((tp, _, _)) = rounds.get($round) {
                        input
                            .activate()
                            .session(&cap.delayed(&TimePoint(*tp)))
                            .give_iterator(parsed[$round].clone().into_iter());
                    }
                };
            }
            match feed {
                Feed::Together => {
                    for (round, (tp, ts, _)) in rounds.iter().enumerate() {
                        if leader {
                            time_input
                                .activate()
                                .session(&time_cap.delayed(&TimePoint(*tp)))
                                .give(*ts);
                            give_data!(round);
                        }
                        worker.step();
                    }
                }
                Feed::DataThenTime => {
                    for round in 0..rounds.len() {
                        if leader {
                            give_data!(round);
                        }
                        worker.step();
                    }
                    for (tp, ts, _) in rounds.iter() {
                        if leader {
                            time_input
                                .activate()
                                .session(&time_cap.delayed(&TimePoint(*tp)))
                                .give(*ts);
                        }
                        worker.step();
                    }
                }
                Feed::DataThenTimeDescending => {
                    for round in 0..rounds.len() {
                        if leader {
                            give_data!(round);
                        }
                        worker.step();
                    }
                    for (tp, ts, _) in rounds.iter().rev() {
                        if leader {
                            time_input
                                .activate()
                                .session(&time_cap.delayed(&TimePoint(*tp)))
                                .give(*ts);
                        }
                        worker.step();
                    }
                }
                Feed::DataLeads(lead) => {
                    for round in 0..rounds.len() + lead {
                        if leader {
                            give_data!(round);
                            if let Some((tp, ts, _)) =
                                round.checked_sub(lead).and_then(|r| rounds.get(r))
                            {
                                time_input
                                    .activate()
                                    .session(&time_cap.delayed(&TimePoint(*tp)))
                                    .give(*ts);
                            }
                        }
                        // Two steps so each edge gets drained on its own
                        // activation; in one the operator reads its time input
                        // first and the separation is lost.
                        worker.step();
                        worker.step();
                    }
                }
            }
            worker.step();
        })
        .unwrap();

        // A satisfaction range may span tps that the trace never contained.
        // Only real time points carry a verdict, so compare on those.
        let real: BTreeSet<usize> = rounds.iter().map(|(tp, _, _)| *tp).collect();
        let mut out: Verdicts = BTreeSet::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    let rendered = val
                        .iter()
                        .map(|c| c.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    for tp in flatten_transmission_ranges(tps) {
                        if real.contains(&tp) {
                            out.insert((rendered.clone(), tp));
                        }
                    }
                }
            }
        }
        out
    }

    /// Clusters of two alphas whose ONCE windows overlap, over a trace whose
    /// time points are SPARSE.
    ///
    /// Per cluster at `base`: alphas at `base` and `base + 3`, then a bare time
    /// point at `base + 5`. Under `[0,3]` (ts == tp) the two runs are not
    /// adjacent, so nothing merges until the `base + 3` time event hands both
    /// the same reach at once -- the merge path under test. `base + 5` is then
    /// reachable ONLY from the later alpha, so it disappears if the merged run
    /// forgets that alpha's tp.
    fn sparse_overlapping_trace() -> Vec<Round> {
        let mut rounds = Vec::new();
        for k in 0..4usize {
            let base = 20 * k + 1;
            rounds.push((base, base, vec!["A(1,2)".to_string()]));
            rounds.push((base + 3, base + 3, vec!["A(1,2)".to_string()]));
            // Bare time point: reachable from the second alpha only.
            let tail: Vec<String> = if k == 1 {
                // One cluster also carries the anti-join's beta, so the
                // AND NOT arm is not vacuous.
                vec!["B(1,2)".to_string()]
            } else {
                vec![]
            };
            rounds.push((base + 5, base + 5, tail));
        }
        rounds
    }

    /// Which way the operator reaches. The two share the grouping of pending
    /// extensions (`runs::fold::group_extensions`), which is where the regression lived,
    /// so EVENTUALLY is the sibling that must be pinned alongside ONCE.
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Dir {
        /// ONCE: looks BACKWARD, so the merged run is bounded by the LATEST tp.
        Past,
        /// EVENTUALLY: looks FORWARD, so it is bounded by the EARLIEST tp.
        Future,
    }

    /// Reference semantics computed straight off the trace.
    ///
    /// `(ONCE [0,b] A(x0,x1)) AND NOT B(x0,x1)` holds at tp j for valuation v iff
    /// some A(v) sits at an i <= j with `ts_j - ts_i` in `[0,b]`; the EVENTUALLY
    /// form is the mirror, some A(v) at an i >= j with `ts_i - ts_j` in `[0,b]`.
    /// For the anti-join form, additionally no B(v) at j.
    fn reference(rounds: &[Round], b: usize, anti: bool, dir: Dir) -> Verdicts {
        let args_of = |f: &str, pred: &str| -> Option<String> {
            f.strip_prefix(pred)
                .and_then(|s| s.strip_prefix("("))
                .and_then(|s| s.strip_suffix(")"))
                .map(|s| s.to_string())
        };
        let mut out = BTreeSet::new();
        for (j, (tp_j, ts_j, _)) in rounds.iter().enumerate() {
            let mut reached = BTreeSet::new();
            // Past scans the prefix up to j, future the suffix from j.
            let window: Box<dyn Iterator<Item = &Round>> = match dir {
                Dir::Past => Box::new(rounds.iter().take(j + 1)),
                Dir::Future => Box::new(rounds.iter().skip(j)),
            };
            for (_, ts_i, facts) in window {
                let delta = match dir {
                    Dir::Past => ts_j.checked_sub(*ts_i),
                    Dir::Future => ts_i.checked_sub(*ts_j),
                };
                if delta.is_some_and(|d| d <= b) {
                    for f in facts {
                        if let Some(v) = args_of(f, "A") {
                            reached.insert(v);
                        }
                    }
                }
            }
            let blocked: BTreeSet<String> =
                rounds[j].2.iter().filter_map(|f| args_of(f, "B")).collect();
            for v in reached {
                if !anti || !blocked.contains(&v) {
                    out.insert((v, *tp_j));
                }
            }
        }
        out
    }

    /// The mirror of [`sparse_overlapping_trace`] for the FORWARD-reaching
    /// operators: the bare time point comes FIRST, so it is reachable only from
    /// the later of the two alphas. Same shape, same merge path, opposite
    /// direction.
    fn sparse_overlapping_trace_future() -> Vec<Round> {
        let mut rounds = Vec::new();
        for k in 0..4usize {
            let base = 20 * k + 1;
            // Bare time point: reachable from the FIRST alpha below only.
            let head: Vec<String> = if k == 1 {
                vec!["B(1,2)".to_string()]
            } else {
                vec![]
            };
            rounds.push((base, base, head));
            rounds.push((base + 2, base + 2, vec!["A(1,2)".to_string()]));
            rounds.push((base + 5, base + 5, vec!["A(1,2)".to_string()]));
        }
        rounds
    }

    /// For SINCE / UNTIL, whose positive side must hold at EVERY position between
    /// the witness and the query point. A sparse alpha makes them vacuous, so this
    /// trace runs alphas contiguously and puts the beta at one end of each
    /// cluster, giving a satisfiable band in both directions.
    fn dense_alpha_sparse_beta_trace() -> Vec<Round> {
        let mut rounds = Vec::new();
        for k in 0..4usize {
            let base = 10 * k + 1;
            // beta at the low end: witnesses SINCE looking back, and UNTIL from
            // the far side of the band looking forward.
            rounds.push((base, base, vec!["B(1,2)".to_string(), "A(1,2)".to_string()]));
            for off in 1..4usize {
                rounds.push((base + off, base + off, vec!["A(1,2)".to_string()]));
            }
            // beta at the high end too, so UNTIL has a witness ahead of the band.
            rounds.push((base + 4, base + 4, vec!["A(1,2)".to_string(), "B(1,2)".to_string()]));
            // a gap in the alpha run: the band must not cross it
            rounds.push((base + 6, base + 6, vec![]));
        }
        rounds
    }

    const WORKER_COUNTS: [usize; 4] = [1, 2, 4, 6];
    const FEEDS: [Feed; 5] = [
        Feed::Together,
        Feed::DataThenTime,
        Feed::DataLeads(1),
        Feed::DataLeads(2),
        Feed::DataThenTimeDescending,
    ];
    const FAMILY: [(&str, usize, bool); 4] = [
        ("ONCE [0,3] A(x0,x1)", 3, false),
        ("(ONCE [0,3] A(x0,x1)) AND NOT B(x0,x1)", 3, true),
        ("ONCE [0,5] A(x0,x1)", 5, false),
        ("(ONCE [0,5] A(x0,x1)) AND NOT B(x0,x1)", 5, true),
    ];
    const EVENTUALLY_FAMILY: [(&str, usize, bool); 4] = [
        ("EVENTUALLY [0,3] A(x0,x1)", 3, false),
        ("(EVENTUALLY [0,3] A(x0,x1)) AND NOT B(x0,x1)", 3, true),
        ("EVENTUALLY [0,5] A(x0,x1)", 5, false),
        ("(EVENTUALLY [0,5] A(x0,x1)) AND NOT B(x0,x1)", 5, true),
    ];

    /// The worker-count property WITHOUT a reference implementation.
    ///
    /// Absolute correctness needs semantics per operator; worker-count
    /// independence does not, it only needs the runs to agree with each other.
    /// That is the entire bug class, so this covers families whose reference
    /// semantics are too subtle to reimplement trustworthily here -- a wrong
    /// reference would fail for its own reasons and teach nothing.
    fn agree_across_workers_and_feeds(policy: &str, rounds: &[Round]) {
        let baseline = run(policy, rounds, 1, Feed::Together);
        for w in WORKER_COUNTS {
            for feed in FEEDS {
                let got = run(policy, rounds, w, feed);
                assert_eq!(
                    baseline, got,
                    "`{policy}` at {w} worker(s) under {feed:?} disagrees with 1 worker: \
                     missing {:?}, extra {:?}",
                    baseline.difference(&got).collect::<Vec<_>>(),
                    got.difference(&baseline).collect::<Vec<_>>()
                );
            }
        }
    }

    /// The property itself: same trace, same verdicts, whatever the worker
    /// count. Every feed is exercised at every count, because at more than one
    /// worker the runtime picks the feed for you and only `Together` is the
    /// order a single worker is guaranteed to see.
    #[test]
    fn once_family_verdicts_are_worker_count_independent() {
        let rounds = sparse_overlapping_trace();
        for (policy, b, anti) in FAMILY {
            let expected = reference(&rounds, b, anti, Dir::Past);
            for w in WORKER_COUNTS {
                for feed in FEEDS {
                    let got = run(policy, &rounds, w, feed);
                    assert_eq!(
                        expected, got,
                        "`{policy}` at {w} worker(s) under {feed:?}: missing {:?}, extra {:?}",
                        expected.difference(&got).collect::<Vec<_>>(),
                        got.difference(&expected).collect::<Vec<_>>()
                    );
                }
            }
        }
    }

    /// EVENTUALLY shares the grouping with ONCE, and it is the half that
    /// was already correct: the shared merge kept the EARLIEST tp, which is what a
    /// backward-reaching run needs. So this pins the direction that the ONCE fix
    /// must not have broken, against the same reference machinery.
    #[test]
    fn eventually_family_verdicts_are_worker_count_independent() {
        let rounds = sparse_overlapping_trace_future();
        for (policy, b, anti) in EVENTUALLY_FAMILY {
            let expected = reference(&rounds, b, anti, Dir::Future);
            for w in WORKER_COUNTS {
                for feed in FEEDS {
                    let got = run(policy, &rounds, w, feed);
                    assert_eq!(
                        expected, got,
                        "`{policy}` at {w} worker(s) under {feed:?}: missing {:?}, extra {:?}",
                        expected.difference(&got).collect::<Vec<_>>(),
                        got.difference(&expected).collect::<Vec<_>>()
                    );
                }
            }
        }
    }

    /// The `[a,b]` variants, whose grouping merges overlapping extensions
    /// instead. That path is structurally immune to the ONCE regression -- the
    /// `[a,b]` run types carry `lowest_tp` AND `highest_tp`, so the merge keeps
    /// both ends explicitly, where a `*Sat0` compresses them into one and had to
    /// choose. Pinned anyway, because "immune by construction" is exactly the kind
    /// of claim that stops being true when someone changes the construction.
    #[test]
    fn interval_variants_are_worker_count_independent() {
        for (rounds, policies) in [
            (
                sparse_overlapping_trace(),
                ["ONCE [1,3] A(x0,x1)", "(ONCE [1,4] A(x0,x1)) AND NOT B(x0,x1)"],
            ),
            (
                sparse_overlapping_trace_future(),
                [
                    "EVENTUALLY [1,3] A(x0,x1)",
                    "(EVENTUALLY [1,4] A(x0,x1)) AND NOT B(x0,x1)",
                ],
            ),
        ] {
            for policy in policies {
                agree_across_workers_and_feeds(policy, &rounds);
            }
        }
    }

    /// The remaining temporal families, on the reference-free property.
    ///
    /// SINCE / UNTIL need the positive side to hold CONTINUOUSLY between the
    /// witness and the query point, so they run on a trace with contiguous alphas
    /// and a sparse beta; PREVIOUS / NEXT only look one position, so the sparse
    /// traces exercise both the reachable and the unreachable case.
    #[test]
    fn other_temporal_families_are_worker_count_independent() {
        let dense = dense_alpha_sparse_beta_trace();
        for policy in [
            "A(x0,x1) SINCE [0,4] B(x0,x1)",
            "A(x0,x1) SINCE [1,4] B(x0,x1)",
            "A(x0,x1) UNTIL [0,4] B(x0,x1)",
            "A(x0,x1) UNTIL [1,4] B(x0,x1)",
            "(NOT A(x0,x1)) SINCE [0,4] B(x0,x1)",
            "(NOT A(x0,x1)) UNTIL [0,4] B(x0,x1)",
        ] {
            agree_across_workers_and_feeds(policy, &dense);
        }

        for policy in ["PREVIOUS [0,3] A(x0,x1)", "NEXT [0,3] A(x0,x1)"] {
            agree_across_workers_and_feeds(policy, &sparse_overlapping_trace());
            agree_across_workers_and_feeds(policy, &sparse_overlapping_trace_future());
        }
    }

    /// The deterministic half: force the alpha-before-time separation that
    /// extra workers only make LIKELY, so the pin does not ride on a race.
    #[test]
    fn once_family_survives_alpha_arriving_before_its_time_event() {
        let rounds = sparse_overlapping_trace();
        for (policy, b, anti) in FAMILY {
            let expected = reference(&rounds, b, anti, Dir::Past);
            for feed in [Feed::DataThenTime, Feed::DataLeads(1), Feed::DataLeads(2)] {
                let got = run(policy, &rounds, 1, feed);
                assert_eq!(
                    expected, got,
                    "`{policy}` under {feed:?}: missing {:?}, extra {:?}",
                    expected.difference(&got).collect::<Vec<_>>(),
                    got.difference(&expected).collect::<Vec<_>>()
                );
            }
        }
    }
}
