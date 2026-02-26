use crate::DataRepresentation::trace_representation::Arguments;

pub type ResultKey = (usize, usize);
pub type ResultValuation = Vec<Arguments>;

#[derive(Clone, Debug)]
pub struct ResultEntry {
    pub key: ResultKey,
    pub valuations: Vec<ResultValuation>,
}

#[derive(Clone, Debug, Default)]
pub struct ResultTrace { entries: Vec<ResultEntry> }

impl ResultTrace {
    pub fn new() -> ResultTrace { ResultTrace { entries: vec![] } }

    pub fn add_entry(&mut self, key: ResultKey, valuations: Vec<ResultValuation>) {
        self.entries.push(ResultEntry { key, valuations });
    }
}

pub fn compare(monitor: ResultTrace, oracle: ResultTrace) -> bool {
    fn aggregate_and_sort(trace: ResultTrace) -> Vec<(ResultKey, Vec<ResultValuation>)> {
        let mut pairs: Vec<(ResultKey, ResultValuation)> = trace.entries
            .into_iter()
            .flat_map(|e| e.valuations.into_iter().map(move |v| (e.key, v)))
            .collect();
        pairs.sort();

        let mut result: Vec<(ResultKey, Vec<ResultValuation>)> = Vec::new();
        for (key, val) in pairs {
            if let Some(last) = result.last_mut().filter(|(k, _)| *k == key) {
                last.1.push(val); } else { result.push((key, vec![val])); }
        }
        result
    }

    let monitor_agg = aggregate_and_sort(monitor);
    let oracle_agg = aggregate_and_sort(oracle);

    if monitor_agg.len() != oracle_agg.len() {
        println!("Key count mismatch: monitor has {} keys, oracle has {} keys", monitor_agg.len(), oracle_agg.len());
        return false;
    }

    for (i, ((m_key, m_vals), (o_key, o_vals))) in monitor_agg.iter().zip(oracle_agg.iter()).enumerate() {
        if m_key != o_key {
            println!("Key mismatch at position {}: monitor has {:?}, oracle has {:?}", i, m_key, o_key);
            return false;
        }
        if m_vals.len() != o_vals.len() {
            println!("Tuple count mismatch at key {:?}: monitor has {} tuples, oracle has {} tuples", m_key, m_vals.len(), o_vals.len());
            return false;
        }
        if m_vals != o_vals {
            println!("Tuple mismatch at key {:?}:", m_key);
            for (j, (m_val, o_val)) in m_vals.iter().zip(o_vals.iter()).enumerate() {
                if m_val != o_val { println!("  Tuple {}: monitor has {:?}, oracle has {:?}", j, m_val, o_val); }
            }
            return false;
        }
    }
    true
}