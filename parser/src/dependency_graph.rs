use dependency::Dependency;
use std::collections::HashMap;
use std::collections::HashSet;
use types::Formula;

use types::calculate_hash;

pub struct DependencyGraph {
    h: HashMap<u64, Dependency>
}

impl DependencyGraph {

    pub fn new() -> DependencyGraph {
        DependencyGraph {h: HashMap::new()}
    }

    // Inserts the given dependency in the graph and sets up the bidirectional dependency between
    // its dependants and itself.
    // Returns true if the insertion was executed successfully and false otherwise.
    pub fn insert(&mut self, dep: Dependency) -> bool {
        let hash = calculate_hash(&dep);
        
        // Insertion implies that the dependency is not in the graph. If it is, the insertion is
        // invalidated.
        if self.h.contains_key(&hash) { return false; } 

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

    #[test]
    fn valid_insertion() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_no_dependencies(build_true());

        let success = graph.insert(dep);

        assert!(success);
    }

    #[test]
    fn invalid_insertion() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_no_dependencies(build_true());

        graph.insert(dep.clone());
        let success = graph.insert(dep);

        assert!(!success);
    }

    #[test]
    fn peek_returns_value_when_key_is_present() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_no_dependencies(build_true());
        graph.insert(dep.clone());

        let actual = graph.peek(calculate_hash(&dep)).unwrap_or_else(|| Dependency::error());

        assert_eq!(dep, actual);
    }

    #[test]
    fn peek_returns_none_when_key_is_not_present() {
        let mut graph = DependencyGraph::new();

        let dep = Dependency::new_no_dependencies(build_true());

        let present = graph.peek(calculate_hash(&dep)).is_some();

        assert!(!present);
    }

    #[test]
    fn valid_update() {
        let mut graph = DependencyGraph::new();

        let mut dep = Dependency::new_no_dependencies(build_true());

        graph.insert(dep.clone());

        dep.add_priority_dependant(&Dependency::new_no_dependencies(build_true()));
        let success = graph.update_dependency(dep.clone());

        assert!(success);

        let actual = graph.peek(calculate_hash(&dep)).unwrap_or_else(|| Dependency::error());
        
        assert_eq!(dep, actual);
    }
    
    #[test]
    fn invalid_update() {
        let mut graph = DependencyGraph::new();

        let mut dep = Dependency::new_no_dependencies(build_true());
        
        let success = graph.update_dependency(dep.clone());

        assert!(!success);
    }

}
