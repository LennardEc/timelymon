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
        //   dep.dependency <-> subdep.dependant
        dep.get_dependencies().into_iter()
            .for_each(|dep_hash| {
                if let Some(subdep) = self.h.get_mut(&dep_hash) {
                    subdep.add_dependant(&dep);
                }
            });

        match dep.f {
            Formula::Fact(_, _) | Formula::True | Formula::False => {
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
        self.h.remove(&hash);

        // TODO: verify that update is correct and keeps the invariants of the graph
        self.insert(dep)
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

        dep.add_dependant(&Dependency::new_empty(build_true()));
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
    fn insertion_updates_dependants() {
        let mut graph = DependencyGraph::new();

        let lhs = TEST_FORMULA!(x => 4);
        let lhs_hash = calculate_hash(&lhs);
        let lhs_dep = Dependency::new_empty(lhs.clone());
        
        let rhs = TEST_FORMULA!(x => 5);
        let rhs_hash = calculate_hash(&rhs);
        let rhs_dep = Dependency::new_empty(rhs.clone());
        
        let f = build_conj(lhs, rhs);
        
        let mut dependencies = HashSet::new();
        dependencies.insert(lhs_hash);
        dependencies.insert(rhs_hash);
        
        let mut f_dep = Dependency::new_no_dependants(f.clone(), dependencies);
    
        graph.insert(lhs_dep);
        graph.insert(rhs_dep);
        graph.insert(f_dep);

        let mut expected = HashSet::new();
        expected.insert(calculate_hash(&f));
        
        let lhs_dependants_actual = graph.peek(lhs_hash)
            .unwrap_or(Dependency::error(""))
            .get_dependants();

        let rhs_dependants_actual = graph.peek(rhs_hash)
            .unwrap_or(Dependency::error(""))
            .get_dependants();

        assert_eq!(expected, lhs_dependants_actual);
        assert_eq!(expected, rhs_dependants_actual);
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

        let mut dependencies = HashSet::new();
        dependencies.insert(fst_hash);
        dependencies.insert(snd_hash);

        let dep_trd = Dependency::new_no_dependants(trd.clone(), dependencies);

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
