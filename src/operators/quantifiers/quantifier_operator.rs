use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::operators::quantifiers::dedup_sequence::DedupSequence;
use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
use crate::operators::relational::rel_due::RelDue;
use crate::operators::relational::relational_operators::ends_sooner;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::settled::SettledView;
use crate::types::{TDataTime, TransmissionRange, TransmissionType, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::Operator;
use timely::progress::Timestamp;
use crate::operators::data_structures::types::CleanUp;

pub trait QuantifierOperators<'scope, T: Timestamp> {
    /// Project tuples by removing attributes listed in `unwanted_vars`.
    ///
    /// Inputs:
    /// - `attrs`: full attribute list for the tuples in the stream.
    /// - `unwanted_vars`: attributes to remove from each tuple.
    ///
    /// Returns a pair of (new attribute list, transformed stream).
    fn projection(self, attrs: &[String], unwanted_vars: &[String]) -> MonitorReturn<'scope, T>;
}

impl<'scope> QuantifierOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn projection(
        self,
        attrs: &[String],
        unwanted_vars: &[String],
    ) -> MonitorReturn<'scope, TDataTime> {
        let (indices, new_attrs) = get_wanted_indices(attrs, unwanted_vars);
        let value = indices.clone();
        let exchange = Exchange::new(move |event: &TransmissionType| {
            calculate_hash(&get_wanted_values(&event.0, &value))
        });

        let stream = self.unary_frontier(exchange, "Projection", move |_capability, _info| {
            // No notifications, so no capability per input batch (see
            // TpNotifier for what those cost under the interval order): the
            // projection emits within the activation, under the incoming
            // message's time, and cleans its store at due windows.
            let mut store = ProjectionStore::new();
            let mut data = SettledView::new();
            move |(input, frontier), output| {
                input.for_each(|time, data| {
                    for transmission_type in data.iter() {
                        let new_valuation = get_wanted_values(&transmission_type.0, &indices);
                        let raw_out = store.dedup(&new_valuation, transmission_type.1.clone());
                        if !raw_out.is_empty() {
                            let mut outputs = vec![(new_valuation, raw_out)];
                            output.session(&time).give_container(&mut outputs);
                        }
                    }

                    store.register_time(time.time());
                });

                data.reread([frontier.frontier()]);
                store.clean(&data);
            }
        });
        (new_attrs, stream)
    }
}

/// The projection's dedup store: per projected value, the time points it was
/// emitted at.
///
/// Clean-up at due windows (see rel_due): every key is filed under the due
/// window of its earliest recorded interval, the interval itself, and visited
/// only once the settled set covers it. No input can arrive at a settled time
/// point any more, so a visit forgets only intervals no later input can
/// overlap, and no pass walks all keys. A record is read only by input at its
/// own time point and reads no timestamp, so the input's frontier is all the
/// settled set needs.
///
/// The window is checked against the settled SET: under the interval order a
/// frontier of `{[4, 6], open(10)}` has settled 7..=9 while 4..=6 are live, and
/// the history of 7..=9 can go while the island stays. The history of a live
/// time point stays: forgetting it would let its duplicates through (MFOTL
/// verdicts are a set per time point, with no downstream dedup).
pub(crate) struct ProjectionStore {
    stash: HashMap<Valuation, DedupSequence>,
    due: RelDue,
}

impl ProjectionStore {
    pub(crate) fn new() -> Self {
        Self { stash: HashMap::default(), due: RelDue::new() }
    }

    pub(crate) fn register_time(&mut self, time: &TDataTime) {
        self.due.register_time(time);
    }

    /// The parts of `ranges` not emitted for `key` before.
    pub(crate) fn dedup(&mut self, key: &Valuation, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // Clone-free hit path: the key is only cloned when a NEW dedup
        // sequence is stored and filed (once per distinct key).
        match self.stash.get_mut(key) {
            Some(seqs) => {
                let before = seqs.first_range();
                let raw_out = seqs.dedup(ranges);
                let after = seqs.first_range();
                if starts_or_ends_sooner(before, after) {
                    self.due.touch(key, window_of(after));
                }
                raw_out
            }
            None => {
                let mut seqs = DedupSequence::new();
                let raw_out = seqs.dedup(ranges);
                self.due.file(key.clone(), window_of(seqs.first_range()));
                self.stash.insert(key.clone(), seqs);
                raw_out
            }
        }
    }

    /// Visit the keys whose window the settled set of the input (`view`)
    /// covers. A visit applies the store's clean-up rule below the first live
    /// time point at or after the earliest interval: everything from the
    /// interval up to there is settled.
    pub(crate) fn clean(&mut self, view: &SettledView) {
        self.due.clean(view, &mut self.stash, |seqs, cut| {
            let before = seqs.len();
            let verdict = match seqs.first_range() {
                Some((start, _)) => seqs.clean_up(cut.bound_from(start)),
                // An empty record holds nothing to dedup against.
                None => CleanUp::CleanUp,
            };
            (verdict, seqs.len() < before, window_of(seqs.first_range()))
        });
    }

    /// `clean` under the frontiers `fs`, for the tests, which drive the
    /// passes from raw frontiers.
    #[cfg(test)]
    pub(crate) fn clean_frontiers(&mut self, fs: &[timely::progress::frontier::AntichainRef<'_, TDataTime>]) {
        self.clean(&SettledView::read(fs));
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.stash.len()
    }
}

fn window_of(range: Option<(usize, usize)>) -> Option<DueWindow> {
    range.map(|(start, end)| DueWindow::new(start, end))
}

/// Whether the earliest interval moved earlier at either end: one arrived out
/// of order ahead of it, or merged into it from below.
fn starts_or_ends_sooner(before: Option<(usize, usize)>, after: Option<(usize, usize)>) -> bool {
    ends_sooner(before.map(|r| r.1), after.map(|r| r.1))
        || matches!((before, after), (Some((b, _)), Some((a, _))) if a < b)
}

fn get_wanted_values(tuple: &[Constant], indices: &[usize]) -> Vec<Constant> {
    indices.iter().map(|&i| tuple[i].clone()).collect()
}
