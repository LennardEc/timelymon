use std::fs;
use crate::data_types::data_types::{DeltaSetting, History};

pub fn undo(hist: &mut History, setting: DeltaSetting) {
    if hist.undo.is_empty() {return;}
    if let Ok(prefix) = fs::read_to_string(setting.data_file_current.clone()) {
        let (redo_act, str) = hist.undo.pop().unwrap();
        hist.redo.push(redo_act);
        let res = format!("{prefix}\n{str}");
        let _ = fs::write(setting.data_file_current.clone(), res);
    }
}