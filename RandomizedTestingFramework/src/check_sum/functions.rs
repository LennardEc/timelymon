use std::{
    path::{Path, PathBuf},
    collections::HashMap,
};
use checksums::Algorithm::SHA3256;
use checksums::hash_file;
use serde::{Serialize, Deserialize};
use walkdir::WalkDir;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectoryChecksum {
    checksums: HashMap<PathBuf, String>,
    path_to_prefix: String
}

impl DirectoryChecksum {
    pub fn new(s: String) -> Self {
        Self {
            checksums: HashMap::new(),
            path_to_prefix: s
        }
    }

    /// Create checksums for all files in a directory
    pub fn create(&mut self) {
        let dir_path = Path::new(&self.path_to_prefix);
        for entry in WalkDir::new(dir_path) {
            if let Ok(entry) = entry {
                let path = entry.path();
                if path.is_file() {
                    let checksum = hash_file(path, SHA3256);
                    let path_buf = PathBuf::from(path);
                    // exclude result files written by any other tool than VeriMon
                    let path_str = path.to_str().unwrap();
                    if !path_str.contains("result_monpoly") && !path_str.contains("result_timely") {
                        self.checksums.insert(path_buf, checksum);
                    }
                }
            }
        }
    }

    pub fn verify(&mut self, new_check: Self) -> bool {
        let mut ground_stripped: HashMap<PathBuf, String> = HashMap::with_capacity(self.checksums.len());
        for (path, check_sum) in self.checksums.iter() {
            let stripped = path.strip_prefix(self.path_to_prefix.clone()).unwrap();
            let _ = ground_stripped.insert(PathBuf::from(stripped), check_sum.clone());
        }

        let mut new_stripped: HashMap<PathBuf, String> = HashMap::with_capacity(new_check.checksums.len());
        for (path, check_sum) in new_check.checksums.iter() {
            let stripped = path.strip_prefix(new_check.path_to_prefix.clone()).unwrap();
            let _ = new_stripped.insert(PathBuf::from(stripped), check_sum.clone());
        }

        if ground_stripped.len() < new_stripped.len() {
            println!("New files not in Old");
            for (path, _) in new_stripped.iter() {
                if !ground_stripped.contains_key(path) {
                    println!("  {:?}", path);
                }
            }
            return false
        }

        if ground_stripped.len() > new_stripped.len() {
            println!("Old files not in New");
            for (path, _) in ground_stripped.iter() {
                if !new_stripped.contains_key(path) {
                    println!("  {:?}", path);
                }
            }
            return false
        }

        ground_stripped == new_stripped
    }

    pub fn save_to_string(&self) -> String {
        if let Ok(serialized) = serde_json::to_string_pretty(&self) {
            serialized
        } else { panic!("Serilazation failed") }
    }
}

pub fn load_from_string(s: String) -> DirectoryChecksum {
    if let Ok(map) = serde_json::from_str(&s) {
        map
    } else { panic!("Failed to build DirectoryChecksum from stored string") }
}