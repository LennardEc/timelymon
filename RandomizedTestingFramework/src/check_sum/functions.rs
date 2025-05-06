use std::{path::{Path, PathBuf}, collections::HashMap,};
use std::str::FromStr;
use checksums::{Algorithm, hash_file};
use serde::{Serialize, Deserialize};
use walkdir::WalkDir;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectoryChecksum {
    checksums: HashMap<PathBuf, String>,
    path_to_prefix: String,
    algo: String
}

impl DirectoryChecksum {
    pub fn new(s: String) -> Self {
        Self {
            checksums: HashMap::new(),
            path_to_prefix: s,
            algo: format!("SHA3256")
        }
    }

    /// Create checksums for all files in a directory
    pub fn create(&mut self) {
        let dir_path = Path::new(&self.path_to_prefix);
        for entry in WalkDir::new(dir_path) {
            if let Ok(entry) = entry {
                let path = entry.path();
                if path.is_file() {
                    let checksum = hash_file(path, Algorithm::from_str(&*self.algo).unwrap());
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

    pub fn checksum_map_without_prefix(&self) -> HashMap<PathBuf, String> {
        let mut as_vec: Vec<(PathBuf, String)> = self.checksums.clone().into_iter().collect();;
        let stripped: Vec<(PathBuf, String)> = as_vec.iter().map(|(path, s)| {
            let path_b = PathBuf::from(path.strip_prefix(self.path_to_prefix.clone()).unwrap());
            (path_b, s.clone())
        }).collect();
        let mut res_map = HashMap::with_capacity(stripped.len());
        for (k,v) in stripped { let _ = res_map.insert(k, v); }
        res_map
    }

    pub fn strip_path(&self, pb: PathBuf, p: &str) -> PathBuf {
        PathBuf::from(pb.strip_prefix(p).unwrap())
    }

    pub fn file_hash(&self, pb: PathBuf) -> String {
        hash_file(&*pb, Algorithm::from_str(&*self.algo).unwrap())
    }

    pub fn identical_file(&self, stripped_checksums: &mut HashMap<PathBuf, String>, path_b: PathBuf, prefix: &str) -> bool {
        if !Path::exists(path_b.as_path()) { return false }

        if let Some(hash) = stripped_checksums.get(&self.strip_path(path_b.clone(), &*format!("{}/", prefix))) {
            *hash == self.file_hash(path_b)
        } else { false }
    }
}

pub fn load_from_string(s: String) -> DirectoryChecksum {
    if let Ok(map) = serde_json::from_str(&s) {
        map
    } else { panic!("Failed to build DirectoryChecksum from stored string") }
}

#[test]
fn t() {
    let mut x = DirectoryChecksum::new(format!(""));
    let mut stripped = HashMap::new();
    let _ = stripped.insert(PathBuf::from(format!("Operators_5/Free_variables_2/op5fv2i0/op5fv2i0.mfotl")), format!("xx"));

    let path = PathBuf::from(format!("/Users/krq770/CLionProjects/timelymon/data/Experiments/Operators_5/Free_variables_2/op5fv2i0/op5fv2i0.mfotl"));
    let p = "/Users/krq770/CLionProjects/timelymon/data/Experiments/";

    x.identical_file(&mut stripped, path, p);
}