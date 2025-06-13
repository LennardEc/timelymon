use std::fs;
use crate::data_types::data_types::{History};
use crate::paths::PATH_TO_DELTA_DEBUG;

impl History {
    pub fn undo(&mut self) {
        println!("Undo counter {:?}", self.undo_counter);
        if self.undo_counter == 0usize { return; }
        let from = format!("{}/{}/history/undo/undo_{}",PATH_TO_DELTA_DEBUG, self.name, self.undo_counter);
        let to = format!("{PATH_TO_DELTA_DEBUG}/{}/data.csv", self.name);

        self.redo_counter += 1;
        println!("In undo update counter {:?}", self.redo_counter);
        let to_redo =  format!("{}/{}/history/redo/redo_{}",PATH_TO_DELTA_DEBUG, self.name, self.redo_counter);
        let _ = fs::copy(&to, &to_redo);

        let _ = fs::copy(&from, &to);
        let _ = fs::remove_file(&from);
        self.undo_counter -= 1;
    }

    pub fn register_pre_transformation(&mut self) {
        self.undo_counter += 1;
        let from = format!("{PATH_TO_DELTA_DEBUG}/{}/data.csv", self.name);
        let to = format!("{PATH_TO_DELTA_DEBUG}/{}/history/undo/undo_{}", self.name, self.undo_counter);
        let _ = fs::copy(&from, &to);
    }
}