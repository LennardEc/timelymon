use crate::DataRepresentation::formats::OUTPUT;
pub(crate) use crate::DataRepresentation::result_trace_representation::ResultTrace;
use crate::DataRepresentation::trace_representation::Arguments;

pub trait ResultFormats {
    fn convert(&self, content: String) -> ResultTrace;
}

impl ResultFormats for OUTPUT {
    fn convert(&self, content: String) -> ResultTrace {
        let mut result = ResultTrace::new();

        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() { continue; }

            let Some(rest) = line.strip_prefix('@') else { continue };
            let Some((ts_str, rest)) = rest.split_once(' ') else { continue };
            let Ok(ts) = ts_str.parse::<usize>() else { continue };

            let Some(tp_start) = rest.find("(time point ") else { continue };
            let tp_content = &rest[tp_start + "(time point ".len()..];
            let Some(tp_end) = tp_content.find(')') else { continue };
            let Ok(tp) = tp_content[..tp_end].parse::<usize>() else { continue };

            let Some(colon_pos) = rest.find(':') else { continue };
            let valuations_str = rest[colon_pos + 1..].trim();

            let mut valuations = Vec::new();
            let mut chars = valuations_str.chars().peekable();

            while let Some(&c) = chars.peek() {
                if c == '(' {
                    chars.next(); // consume '('
                    let mut tuple_content = String::new();
                    let mut depth = 1;
                    while depth > 0 {
                        if let Some(ch) = chars.next() {
                            match ch {
                                '(' => { depth += 1; tuple_content.push(ch); }
                                ')' => { depth -= 1; if depth > 0 { tuple_content.push(ch); } }
                                _ => tuple_content.push(ch),
                            }
                        } else { break; }
                    }

                    // Parse the tuple content into Arguments
                    let valuation: Vec<Arguments> = if tuple_content.is_empty() {
                        Vec::new()
                    } else {
                        tuple_content
                            .split(',')
                            .filter_map(|s| {
                                let s = s.trim();
                                if s.is_empty() {
                                    None
                                } else if let Ok(num) = s.parse::<usize>() {
                                    Some(Arguments::Int(num))
                                } else {
                                    Some(Arguments::String(s.to_string()))
                                }
                            })
                            .collect()
                    };
                    valuations.push(valuation);
                } else {
                    chars.next();
                }
            }
            result.add_entry((tp, ts), valuations);
        }

        result
    }
}