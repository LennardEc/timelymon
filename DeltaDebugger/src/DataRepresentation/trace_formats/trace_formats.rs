use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::fs;

use crate::DataRepresentation::formats::{CSV, LOG};
use crate::DataRepresentation::trace_representation::{Arguments, Entry, Trace, TraceEntry, Valuation, Watermark};

pub trait TraceFormats {
    fn read(&self, file: &str) -> Trace;
    fn write(&self, file: &str, trace: &Trace);
}


impl TraceFormats for LOG {
    fn read(&self, file: &str) -> Trace {
        let file = fs::File::open(file).expect("Failed to open file");
        let reader = BufReader::new(file);

        let mut entries = Vec::new();

        for (index, line) in reader.lines().enumerate() {
            let line = line.expect("Failed to read line");
            let trimmed = line.trim();

            if !trimmed.starts_with('@') {
                continue;
            }

            let rest = &trimmed[1..];
            let mut parts = rest.splitn(2, ' ');
            let ts: usize = parts.next()
                .and_then(|s| s.parse().ok())
                .expect("Invalid ts format in LOG");

            let predicates_str = parts.next().unwrap_or("");

            let mut valuations: Vec<Valuation> = Vec::new();
            let mut current_name = String::new();
            let mut chars = predicates_str.chars().peekable();

            while let Some(c) = chars.next() {
                match c {
                    '(' => {
                        // Parse arguments until ')'
                        let mut args_str = String::new();
                        while let Some(&inner) = chars.peek() {
                            if inner == ')' {
                                chars.next();
                                break;
                            }
                            args_str.push(chars.next().unwrap());
                        }

                        let args: Vec<Arguments> = args_str
                            .split(',')
                            .filter(|s| !s.is_empty())
                            .map(|s| {
                                s.trim().parse::<usize>()
                                    .map(Arguments::Int)
                                    .unwrap_or_else(|_| Arguments::String(s.trim().to_string()))
                            })
                            .collect();

                        valuations.push((current_name.clone(), args));
                    }
                    ';' => { }
                    _ if c.is_alphabetic() || c == '_' => {
                        // Start of a new predicate name
                        current_name.clear();
                        current_name.push(c);
                        while let Some(&next) = chars.peek() {
                            if next.is_alphanumeric() || next == '_' {
                                current_name.push(chars.next().unwrap());
                            } else {
                                break;
                            }
                        }
                    }
                    _ => {}
                }
            }

            if !valuations.is_empty() {
                entries.push(Entry::Data(TraceEntry {
                    key: (index, ts), // tp is the line number
                    satisfaction: valuations,
                    original_index: index,
                }));
            }
        }

        Trace::from_entries(entries)
    }

    fn write(&self, file: &str, trace: &Trace) {
        let mut file = fs::File::create(file).expect("Failed to create file");

        // Group entries by key (tp, ts), ignoring watermarks
        let mut grouped: BTreeMap<(usize, usize), Vec<&Valuation>> = BTreeMap::new();

        for entry in trace.iterate() {
            if let Entry::Data(data) = entry {
                grouped.entry(data.key)
                    .or_default()
                    .extend(data.satisfaction.iter());
            }
        }

        for ((_, ts), valuations) in grouped {
            let mut by_name: BTreeMap<&String, Vec<&Vec<Arguments>>> = BTreeMap::new();
            for (name, args) in &valuations {
                by_name.entry(name).or_default().push(args);
            }

            let mut line = format!("@{}", ts);
            for (name, args_list) in by_name {
                line.push(' ');
                line.push_str(name);
                for args in args_list {
                    line.push('(');
                    let args_str: Vec<String> = args.iter().map(|a| match a {
                        Arguments::Int(n) => n.to_string(),
                        Arguments::String(s) => s.clone(),
                    }).collect();
                    line.push_str(&args_str.join(","));
                    line.push(')');
                }
            }

            line.push(';');
            writeln!(file, "{}", line).expect("Failed to write line");
        }
    }
}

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