use types::Formula;
use std::collections::HashSet;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

#[derive(Eq, PartialEq, Clone, Debug)]
pub struct Dependency {
    pub f: Formula,
    dependencies: HashSet<u64>,
    dependants: HashSet<u64>,
}

impl Dependency {
    pub fn new(f: Formula, dependencies: HashSet<u64>, dependants: HashSet<u64>)
        -> Dependency {
        Dependency { f, dependencies, dependants}
    }

    pub fn new_no_dependants(f: Formula, dependencies: HashSet<u64>) -> Dependency {
        Dependency::new(f, dependencies, HashSet::new())
    }
    
    pub fn new_empty(f: Formula) -> Dependency {
        Dependency::new_no_dependants(f, HashSet::new())
    }

    pub fn error(message: &str) -> Dependency {
        Dependency::new_empty(Formula::FormulaError(message.to_owned()))
    }

    pub fn add_dependant(&mut self, dependant: &Dependency) {
        self.dependants.insert(dependant.calculate_hash());
    }

    pub fn calculate_hash(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.hash(&mut s);
        s.finish()
    }

    pub fn get_dependencies(&self) -> HashSet<u64> {
        self.dependencies.clone()
    }

    pub fn get_dependants(&self) -> HashSet<u64> {
        self.dependants.clone()
    }

    pub fn to_string(&self, map: &HashMap<u64, Dependency>) -> String {
        let mut res = String::new();
        res.push_str(&format!("Formula: {}\n", self.f.to_string()));
        
        if self.dependencies.len() > 0 {
            res.push_str("    Dependencies:\n");
            for d in self.dependencies.iter() {
                res.push_str(&format!(
                        "        {}\n", map.get(&d).unwrap().f.to_string()));
            }
        }
        
        if self.dependants.len() > 0 {
            res.push_str("    Dependants:\n");
            for d in self.dependants.iter() {
                res.push_str(&format!(
                        "        {}\n", map.get(&d).unwrap().f.to_string()));
            }
        }
        
        res
    }
}

impl Hash for Dependency {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.f.hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use types::*;
    use types::Formula::*;
    use constants;

    #[test]
    fn test_hashing() {
        let f = TEST_FORMULA!();
        let expected = calculate_hash(&f);
        
        let dep = Dependency::new_empty(f);
        let actual = dep.calculate_hash();

        assert_eq!(expected, actual);
    }
    
    #[test]
    fn test_hashing_wrong() {
        let f1 = TEST_FORMULA!();
        let f1_hash = calculate_hash(&f1);
        
        let f2 = build_not(build_fact_int("p", vec![1]));
        let dep = Dependency::new_empty(f2);
        let dep_hash = dep.calculate_hash();

        assert_ne!(f1_hash, dep_hash);
    }
}
