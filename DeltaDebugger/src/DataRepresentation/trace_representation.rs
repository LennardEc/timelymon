use std::collections::HashSet;

#[derive(Eq, PartialEq, Clone, Debug, Ord, PartialOrd, Hash)]
pub enum Arguments {
    Int(usize),
    String(String)
}

pub type Valuation = Vec<Arguments>;
type TraceKey = (usize, usize);

#[derive(Clone, Debug, PartialEq)]
enum Satisfaction {
    Proposition(bool),
    Valuations(Vec<Valuation>)
}

impl Satisfaction {
    fn prop_type(&self) -> bool {
        match self {
            Satisfaction::Proposition(_) => true,
            Satisfaction::Valuations(_) => false
        }
    }

    fn valuations(&self) -> &Vec<Valuation> {
        match self {
            Satisfaction::Proposition(_) => panic!("Satisfaction propositions are not yet implemented"),
            Satisfaction::Valuations(v) => v
        }
    }
}

#[derive(Clone, Debug)]
pub struct TraceEntry {
    pub key: TraceKey,
    pub satisfaction: Satisfaction,
    pub original_index: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Trace {
    entries: Vec<TraceEntry>,
}

impl Trace {
    pub fn new() -> Self {
        Trace { entries: Vec::new() }
    }

    pub fn keys(&self) -> Vec<TraceKey> {
        self.entries.iter().map(|e| e.key).collect()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

pub trait TraceOperations {
    fn union_trace(&mut self, other: Trace);
}

impl TraceOperations for Trace {
    fn union_trace(&mut self, other: Trace) {
        self.entries.extend(other.entries);
        self.entries.sort_by_key(|e| e.original_index);
    }
}

pub trait TraceMutations {
    fn vertical_reduction(&mut self) -> Trace;
    fn horizontal_reduction(&mut self) -> Trace;
}

impl TraceMutations for Trace {
    fn vertical_reduction(&mut self) -> Trace {
        let mut removed_entries = Vec::new();
        for entry in self.entries.iter_mut() {
            if let Satisfaction::Valuations(valuations) = &mut entry.satisfaction {
                let split_point = valuations.len() / 2;
                let removed = valuations.drain(split_point..).collect();
                removed_entries.push(TraceEntry {
                    key: entry.key,
                    satisfaction: Satisfaction::Valuations(removed),
                    original_index: entry.original_index,
                });
            }
        }

        Trace { entries: removed_entries }
    }

    fn horizontal_reduction(&mut self) -> Trace {
        let mut indices: Vec<usize> = (0..self.entries.len()).collect();
        indices.sort_by_key(|&i| self.entries[i].key.0);

        let split_point = indices.len() / 2;
        let indices_to_remove: HashSet<usize> =
            indices.into_iter().skip(split_point).collect();

        let mut kept = Vec::new();
        let mut removed = Vec::new();
        for (i, entry) in self.entries.drain(..).enumerate() {
            if indices_to_remove.contains(&i) { removed.push(entry); } else { kept.push(entry); }
        }

        self.entries = kept;
        Trace { entries: removed }
    }
}