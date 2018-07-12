use dependency::Dependency;
use std::collections::HashMap;
use std::collections::HashSet;
use types::Formula;

use types::calculate_hash;

pub struct DependencyGraph {
    base_formulas: HashSet<u64>,
    h: HashMap<u64, Dependency>
}

impl DependencyGraph {

    pub fn new() -> DependencyGraph {
        DependencyGraph {base_formulas: HashSet::new(), h: HashMap::new()}
    }

    // Inserts the given dependency in the graph and sets up the bidirectional dependency between
    // its dependants and itself.
    // Returns true if the insertion was executed successfully and false otherwise.
    pub fn insert(&mut self, dep: Dependency) -> bool {
        let hash = calculate_hash(&dep);
        
        // Insertion implies that the dependency is not in the graph. If it is,
        // the insertion is invalidated.
        if self.h.contains_key(&hash) { return false; } 

        // Set up bidirectional connection between:
        //   dep.current <-> subdep.priority_dependant
        dep.get_current_dependencies().into_iter()
            .for_each(|dep_hash| {
                match self.h.get_mut(&dep_hash) {
                    Some(subdep) => subdep.add_priority_dependant(&dep),
                    None => ()
                }
            });

        // Set up bidirectional connection between:
        //   dep.previous <-> subdep.delayed_dependant
        dep.get_previous_dependencies().into_iter()
            .for_each(|dep_hash| {
                match self.h.get_mut(&dep_hash) {
                    Some(subdep) => subdep.add_delayed_dependant(&dep),
                    None => ()
                }
            });

        match dep.f {
            Formula::Fact(_, _) => {
                self.base_formulas.insert(hash);
            },
            _ => ()
        };

        self.h.insert(hash, dep).is_none()
    }

    // Returns a copy of the entry in the graph, if such exists. Othewise returns None.
    pub fn peek(&self, hash: u64) -> Option<Dependency> {
       let opt = self.h.get(&hash);
       match opt {
           Some(dep) => Some((*dep).clone()),
           None      => None
       }
    }

    // Returns true if the update was executed successfully and false otherwise.
    pub fn update_dependency(&mut self, dep: Dependency) -> bool {
        let hash = calculate_hash(&dep);

        // Updating implies that the dependency must already be in the graph. If it is not, the
        // update is invalidated.
        if !self.h.contains_key(&hash) { return false; }

        // TODO: verify that update is correct and keeps the invariants of the graph
        
        self.h.insert(hash, dep).is_some()
    }

    pub fn contains(&self, key: &u64) -> bool {
        self.h.contains_key(key)
    }

    pub fn issue_subformulas_set(&self) -> HashSet<Formula> {
        let mut h = HashSet::new();

        for dep in self.h.values() {
            h.insert(dep.f.clone());
        }

        h
    }

    pub fn get_base_formulas(&self) -> HashSet<u64> {
        self.base_formulas.clone()
    }

    pub fn print(&self) {
        for (_hash, dep) in self.h.clone() {
            println!("{}", dep.to_string(&self.h));
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use types::*;
    use types::Formula::*;
    use constants;
    use timeunit::TS;
    use std::iter::FromIterator;

    macro_rules! TEST_FORMULA {
        (x => $e:expr) => {build_fact_int("x", vec![$e])}
    }

    #[test]
    fn valid_insertion() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_empty(build_true());

        let success = graph.insert(dep);

        assert!(success);
    }

    #[test]
    fn invalid_insertion() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_empty(build_true());

        graph.insert(dep.clone());
        let success = graph.insert(dep);

        assert!(!success);
    }

    #[test]
    fn peek_returns_value_when_key_is_present() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_empty(build_true());
        graph.insert(dep.clone());

        let actual = graph.peek(calculate_hash(&dep)).unwrap_or_else(|| Dependency::error(""));

        assert_eq!(dep, actual);
    }

    #[test]
    fn peek_returns_none_when_key_is_not_present() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_empty(build_true());

        let present = graph.peek(calculate_hash(&dep)).is_some();

        assert!(!present);
    }

    #[test]
    fn valid_update() {
        let mut graph = DependencyGraph::new();

        let mut dep = Dependency::new_empty(build_true());

        graph.insert(dep.clone());

        dep.add_priority_dependant(&Dependency::new_empty(build_true()));
        let success = graph.update_dependency(dep.clone());

        assert!(success);

        let actual = graph.peek(calculate_hash(&dep)).unwrap_or_else(|| Dependency::error(""));
        
        assert_eq!(dep, actual);
    }
    
    #[test]
    fn invalid_update() {
        let mut graph = DependencyGraph::new();

        let mut dep = Dependency::new_empty(build_true());
        
        let success = graph.update_dependency(dep.clone());

        assert!(!success);
    }

    #[test]
    fn insertion_updates_priority_dependants() {
        let mut graph = DependencyGraph::new();

        let lhs = TEST_FORMULA!(x => 4);
        let lhs_hash = calculate_hash(&lhs);
        let lhs_dep = Dependency::new_empty(lhs.clone());
        
        let rhs = TEST_FORMULA!(x => 5);
        let rhs_hash = calculate_hash(&rhs);
        let rhs_dep = Dependency::new_empty(rhs.clone());
        
        let f = build_conj(lhs, rhs);
        
        let mut current = HashSet::new();
        current.insert(lhs_hash);
        current.insert(rhs_hash);
        
        let mut f_dep = Dependency::new_no_dependants(f.clone(), current.clone(), HashSet::new());
    
        graph.insert(lhs_dep);
        graph.insert(rhs_dep);
        graph.insert(f_dep);

        let mut expected = HashSet::new();
        expected.insert(calculate_hash(&f));
        
        let lhs_priority_dependants_actual = graph.peek(lhs_hash)
            .unwrap_or(Dependency::error(""))
            .get_priority_dependants();

        let rhs_priority_dependants_actual = graph.peek(rhs_hash)
            .unwrap_or(Dependency::error(""))
            .get_priority_dependants();

        assert_eq!(expected, lhs_priority_dependants_actual);
        assert_eq!(expected, rhs_priority_dependants_actual);
    }

    #[test]
    fn insert_updates_delayed_dependants() {
        let mut graph = DependencyGraph::new();
    
        let subf = TEST_FORMULA!(x => 4);
        let subf_hash = calculate_hash(&subf);
        let subf_dep = Dependency::new_empty(subf.clone());
    
        let f = build_temporal(build_concat(build_eval(subf.clone()), build_stub()), DEFAULT_START_TIME!(), TS::infinity());
        let f_hash = calculate_hash(&f);
        
        let mut current = HashSet::new();
        current.insert(subf_hash);
    
        let mut previous = HashSet::new();
        let prev_dep = Dependency::new_no_dependants(build_temporal(build_eval(subf.clone()), DEFAULT_START_TIME!(), TS::infinity()), current.clone(), HashSet::new());
        let prev_dep_hash = prev_dep.calculate_hash();
        previous.insert(prev_dep_hash);
    
        let f_dep = Dependency::new_no_dependants(f, current, previous);
    
        graph.insert(subf_dep);
        graph.insert(prev_dep);
        graph.insert(f_dep);
   
        let mut expected = HashSet::new();
        expected.insert(f_hash);
        
        let actual = graph.peek(prev_dep_hash)
            .unwrap_or(Dependency::error(""))
            .get_delayed_dependants();

        assert_eq!(expected, actual);
    }

    #[test]
    fn base_formulas() {
        let mut graph = DependencyGraph::new();
        let fst = TEST_FORMULA!(x => 1);
        let snd = TEST_FORMULA!(x => 2);
        let trd = build_conj(fst.clone(), snd.clone());

        let fst_hash = calculate_hash(&fst);
        let snd_hash = calculate_hash(&snd);
        let dep_fst = Dependency::new_empty(fst.clone());
        let dep_snd = Dependency::new_empty(snd.clone());
        let dep_trd = Dependency::new_no_dependants(trd.clone(), 
                            HashSet::from_iter(vec![fst_hash, snd_hash]
                                               .iter().cloned()), 
                            HashSet::new());

        graph.insert(dep_fst);
        graph.insert(dep_snd);
        graph.insert(dep_trd);

        let mut expected = HashSet::new();
        expected.insert(fst_hash);
        expected.insert(snd_hash);
        let actual = graph.get_base_formulas();

        assert_eq!(expected, actual);
    }
}
