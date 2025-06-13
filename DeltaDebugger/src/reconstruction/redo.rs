use std::fs;
use crate::data_types::data_types::History;
use crate::paths::PATH_TO_DELTA_DEBUG;

impl History {
    pub fn redo(&mut self) {
        println!("Redo counter {:?}", self.redo_counter);
        if self.redo_counter == 0usize { return; }
        let from = format!("{}/{}/history/redo/redo_{}", PATH_TO_DELTA_DEBUG, self.name, self.redo_counter);
        let to = format!("{}/{}/data.csv", PATH_TO_DELTA_DEBUG, self.name);

        self.undo_counter += 1;
        let to_undo = format!("{}/{}/history/undo/undo_{}", PATH_TO_DELTA_DEBUG, self.name, self.undo_counter);
        let _ = fs::copy(&to, &to_undo);

        let _ = fs::copy(&from, &to);
        let _ = fs::remove_file(&from);
        self.redo_counter -= 1;
    }
}