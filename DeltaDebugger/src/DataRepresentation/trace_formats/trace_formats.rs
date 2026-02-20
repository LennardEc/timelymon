use std::fs;
use std::io::{BufRead, BufReader, Write};
use crate::DataRepresentation::trace_representation::{Arguments, Entry, Trace, TraceEntry, Valuation, Watermark};

pub trait TraceFormats {
    fn read(&self, file: &str) -> Trace;
    fn write(&self, file: &str, trace: &Trace);
}

pub struct LOG {}

pub struct CSV {}

impl TraceFormats for CSV {
    fn read(&self, file: &str) -> Trace {
        let file = fs::File::open(file).expect("Failed to open file");
        let reader = BufReader::new(file);

        let mut entries = Vec::new();

        for (index, line) in reader.lines().enumerate() {
            let line = line.expect("Failed to read line");
            let trimmed = line.trim();

            // Check for watermark format: >Watermark tp<
            if trimmed.starts_with(">Watermark ") && trimmed.ends_with('<') {
                let tp_str = &trimmed[11..trimmed.len()-1];
                let tp: usize = tp_str.parse().expect("Invalid watermark tp format");
                entries.push(Entry::Watermark(Watermark {
                    tp,
                    original_index: index,
                }));
                continue;
            }

            let parts: Vec<&str> = line.split(", ").collect();

            if parts.len() < 3 { continue; }
            let name = parts[0].to_string();

            // Parse tp=value
            let tp: usize = parts[1]
                .strip_prefix("tp=")
                .and_then(|s| s.parse().ok())
                .expect("Invalid tp format");
            let ts: usize = parts[2]
                .strip_prefix("ts=")
                .and_then(|s| s.parse().ok())
                .expect("Invalid ts format");

            let args: Vec<Arguments> = parts[3..]
                .iter()
                .filter_map(|part| {
                    part.split_once('=').map(|(_, val)| {
                        val.parse::<usize>()
                            .map(Arguments::Int)
                            .unwrap_or_else(|_| Arguments::String(val.to_string()))
                    })
                })
                .collect();

            let valuation: Valuation = (name, args);

            entries.push(Entry::Data(TraceEntry {
                key: (tp, ts),
                satisfaction: vec![valuation],
                original_index: index,
            }));
        }

        Trace::from_entries(entries)
    }

    fn write(&self, file: &str, trace: &Trace) {
        let mut file = fs::File::create(file).expect("Failed to create file");

        for entry in trace.iterate() {
            match entry {
                Entry::Watermark(w) => {
                    writeln!(file, ">Watermark {}<", w.tp).expect("Failed to write watermark");
                }
                Entry::Data(data) => {
                    let (tp, ts) = data.key;

                    for (name, args) in &data.satisfaction {
                        let mut line = format!("{}, tp={}, ts={}", name, tp, ts);

                        for arg in args {
                            let arg_str = match arg {
                                Arguments::Int(n) => format!(", x={}", n),
                                Arguments::String(s) => format!(", x={}", s),
                            };
                            line.push_str(&arg_str);
                        }

                        writeln!(file, "{}", line).expect("Failed to write line");
                    }
                }
            }
        }
    }
}