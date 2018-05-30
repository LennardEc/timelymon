use types::Formula;
use std::collections::HashSet;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use types::calculate_hash;

#[derive(Eq, PartialEq, Clone, Debug)]
pub struct Dependency {
    pub f: Formula,
    current: HashSet<u64>,
    previous: HashSet<u64>,
    priority_dependants: HashSet<u64>,
    delayed_dependants: HashSet<u64>
}

impl Dependency {
    pub fn new(f: Formula, curr: HashSet<u64>, prev: HashSet<u64>, priority: HashSet<u64>, delayed: HashSet<u64>) -> Dependency {
        Dependency {
            f: f, 
            previous: prev, 
            current: curr, 
            priority_dependants: priority, 
            delayed_dependants: delayed
        }
    }

    pub fn new_no_dependants(f: Formula, curr: HashSet<u64>, prev: HashSet<u64>) -> Dependency {
        Dependency::new(f, curr, prev, HashSet::new(), HashSet::new())
    }
    
    pub fn new_empty(f: Formula) -> Dependency {
        Dependency::new_no_dependants(f, HashSet::new(), HashSet::new())
    }

    pub fn error() -> Dependency {
        Dependency::new_empty(Formula::FormulaError)
    }

    pub fn add_priority_dependant(&mut self, priotity_dependant: &Dependency) {
        self.priority_dependants.insert(priotity_dependant.calculate_hash());
    }

    pub fn add_delayed_dependant(&mut self, delayed_dependant: &Dependency) {
        self.delayed_dependants.insert(delayed_dependant.calculate_hash());
    }

    pub fn calculate_hash(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.hash(&mut s);
        s.finish()
    }

    pub fn get_current_dependencies(&self) -> HashSet<u64> {
        self.current.clone()
    }

    pub fn get_previous_dependencies(&self) -> HashSet<u64> {
        self.previous.clone()
    }

    pub fn get_priority_dependants(&self) -> HashSet<u64> {
        self.priority_dependants.clone()
    }

    pub fn get_delayed_dependants(&self) -> HashSet<u64> {
        self.delayed_dependants.clone()
    }

    pub fn to_string(&self, map: &HashMap<u64, Dependency>) -> String {
        let mut res = String::new();
        res.push_str(&format!("Formula: {}\n", self.f.to_string()));
        
        if (self.current.len() > 0) {
            res.push_str("    Current dependencies:\n");
            for d in self.current.iter() {
                res.push_str(&format!("        {}\n", map.get(&d).unwrap().f.to_string()));
            }
        }
        
        if (self.previous.len() > 0) {
            res.push_str("    Previous dependencies:\n");
            for d in self.previous.iter() {
                res.push_str(&format!("        {}\n", map.get(&d).unwrap().f.to_string()));
            }
        }
        
        if (self.priority_dependants.len() > 0) {
            res.push_str("    Priority dependants:\n");
            for d in self.priority_dependants.iter() {
                res.push_str(&format!("        {}\n", map.get(&d).unwrap().f.to_string()));
            }
        }
        
        if (self.delayed_dependants.len() > 0) {
            res.push_str("    Delayed dependants:\n");
            for d in self.delayed_dependants.iter() {
                res.push_str(&format!("        {}\n", map.get(&d).unwrap().f.to_string()));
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

    macro_rules! TEST_FORMULA {
        () => {build_conj(build_fact_int("p", vec![1]), build_not(build_fact_int("p", vec![2])))}
    }
    
    #[test]
    fn test_hashing() {
        let f = TEST_FORMULA!();
        let expected = calculate_hash(&f);
        
        let dep = Dependency::new_no_dependants(f, HashSet::new(), HashSet::new());
        let actual = dep.calculate_hash();

        assert_eq!(expected, actual);
    }
    
    #[test]
    fn test_hashing_wrong() {
        let f1 = TEST_FORMULA!();
        let f1_hash = calculate_hash(&f1);
        
        let f2 = build_not(build_fact_int("p", vec![1]));
        let dep = Dependency::new_no_dependants(f2, HashSet::new(), HashSet::new());
        let dep_hash = dep.calculate_hash();

        assert_ne!(f1_hash, dep_hash);
    }

    #[test]
    fn test_add_priority_dependant() {
        let f = TEST_FORMULA!();
        let mut dep = Dependency::new_no_dependants(f, HashSet::new(), HashSet::new());

        let dependant = Dependency::new_no_dependants(build_not(TEST_FORMULA!()), HashSet::new(), HashSet::new());
        dep.add_priority_dependant(&dependant);
        let hash = dependant.calculate_hash();

        assert_eq!(dep.priority_dependants.get(&hash), Some(&hash));
    }

    #[test]
    fn test_add_delayed_dependant() {
        let f = TEST_FORMULA!();
        let mut dep = Dependency::new_no_dependants(f, HashSet::new(), HashSet::new());

        let dependant = Dependency::new_no_dependants(build_not(TEST_FORMULA!()), HashSet::new(), HashSet::new());
        dep.add_delayed_dependant(&dependant);
        let hash = dependant.calculate_hash();

        assert_eq!(dep.delayed_dependants.get(&hash), Some(&hash));
    }
}
