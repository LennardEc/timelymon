use std::collections::HashSet;

#[derive(Eq, PartialEq, Clone, Debug, Ord, PartialOrd, Hash)]
pub enum Arguments {
    Int(usize),
    String(String)
}

pub type Valuation = (String, Vec<Arguments>);
type TraceKey = (usize, usize);

#[derive(Clone, Debug)]
pub struct Watermark {
    pub tp: usize,
    pub original_index: usize,
}

#[derive(Clone, Debug)]
pub struct TraceEntry {
    pub key: TraceKey,
    pub satisfaction: Vec<Valuation>,
    pub original_index: usize,
}

#[derive(Clone, Debug)]
pub enum Entry {
    Data(TraceEntry),
    Watermark(Watermark),
}

impl Entry {
    pub fn original_index(&self) -> usize {
        match self {
            Entry::Data(e) => e.original_index,
            Entry::Watermark(w) => w.original_index,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Trace {
    entries: Vec<Entry>,
}

impl Trace {
    pub fn new() -> Self {
        Trace { entries: Vec::new() }
    }

    pub fn from_entries(entries: Vec<Entry>) -> Self {
        Trace { entries }
    }

    pub fn keys(&self) -> Vec<TraceKey> {
        self.entries.iter().filter_map(|e| {
            match e {
                Entry::Data(entry) => Some(entry.key),
                Entry::Watermark(_) => None,
            }
        }).collect()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn iterate(&self) -> impl Iterator<Item=&Entry> {
        self.entries.iter()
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
        self.entries.sort_by_key(|e| e.original_index());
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
            match entry {
                Entry::Data(data) => {
                    let split_point = data.satisfaction.len() / 2;
                    let removed = data.satisfaction.drain(split_point..).collect();
                    removed_entries.push(Entry::Data(TraceEntry {
                        key: data.key,
                        satisfaction: removed,
                        original_index: data.original_index,
                    }));
                }
                Entry::Watermark(w) => {
                    removed_entries.push(Entry::Watermark(w.clone()));
                }
            }
        }

        Trace { entries: removed_entries }
    }

    fn horizontal_reduction(&mut self) -> Trace {
        let mut indices: Vec<usize> = (0..self.entries.len()).collect();
        indices.sort_by_key(|&i| {
            match &self.entries[i] {
                Entry::Data(e) => e.key.0,
                Entry::Watermark(w) => w.tp,
            }
        });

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