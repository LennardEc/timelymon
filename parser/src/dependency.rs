use types::Formula;
use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use types::calculate_hash;

struct Dependency {
    f: Formula,
    previous: HashSet<Formula>,
    current: HashSet<Formula>,
    priority_dependants: HashSet<u64>,
    delayed_dependants: HashSet<u64>
}

impl Dependency {
    fn new(f: Formula, prev: HashSet<Formula>, curr: HashSet<Formula>) -> Dependency {
        Dependency {
            f: f, 
            previous: prev, 
            current: curr, 
            priority_dependants: HashSet::new(), 
            delayed_dependants: HashSet::new()}
    }

    fn add_priority_dependant(&mut self, priotity_dependant: &Dependency) {
        self.priority_dependants.insert(priotity_dependant.calculate_hash());
    }

    fn add_delayed_dependant(&mut self, delayed_dependant: &Dependency) {
        self.delayed_dependants.insert(delayed_dependant.calculate_hash());
    }

    fn calculate_hash(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.hash(&mut s);
        s.finish()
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
        
        let dep = Dependency::new(f, HashSet::new(), HashSet::new());
        let actual = dep.calculate_hash();

        assert_eq!(expected, actual);
    }
    
    #[test]
    fn test_hashing_wrong() {
        let f1 = TEST_FORMULA!();
        let f1_hash = calculate_hash(&f1);
        
        let f2 = build_not(build_fact_int("p", vec![1]));
        let dep = Dependency::new(f2, HashSet::new(), HashSet::new());
        let dep_hash = dep.calculate_hash();

        assert_ne!(f1_hash, dep_hash);
    }

    #[test]
    fn test_add_priority_dependant() {
        let f = TEST_FORMULA!();
        let mut dep = Dependency::new(f, HashSet::new(), HashSet::new());

        let dependant = Dependency::new(build_not(TEST_FORMULA!()), HashSet::new(), HashSet::new());
        dep.add_priority_dependant(&dependant);
        let hash = dependant.calculate_hash();

        assert_eq!(dep.priority_dependants.get(&hash), Some(&hash));
    }

    #[test]
    fn test_add_delayed_dependant() {
        let f = TEST_FORMULA!();
        let mut dep = Dependency::new(f, HashSet::new(), HashSet::new());

        let dependant = Dependency::new(build_not(TEST_FORMULA!()), HashSet::new(), HashSet::new());
        dep.add_delayed_dependant(&dependant);
        let hash = dependant.calculate_hash();

        assert_eq!(dep.delayed_dependants.get(&hash), Some(&hash));
    }
}
