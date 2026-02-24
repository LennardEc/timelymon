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

// implemented by Oracle and Monitor
pub trait ResultFormats {
    fn read(&self, file: &str) -> ResultTrace;
    fn write(&self, file: &str, trace: &ResultTrace);
}