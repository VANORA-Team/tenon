//! Spatial dependency resolution: service provider mapping, deterministic topological ordering,
//! cycle detection, and transitive dependent traversal.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use indexmap::{IndexMap, IndexSet};

use crate::types::{PluginId, ServiceKey, TenonError, UnitDescriptor};

/// Validated directed acyclic dependency graph over a set of [`UnitDescriptor`]s.
#[derive(Clone, Debug, Default)]
pub struct DependencyGraph {
    nodes: Vec<PluginId>,
    index_by_id: IndexMap<PluginId, usize>,
    provider_by_service: IndexMap<ServiceKey, PluginId>,
    /// `dependencies[u]` holds indices `p` of providers that `u` directly requires.
    dependencies: Vec<IndexSet<usize>>,
    /// `dependents[p]` holds indices `u` of consumers that directly require `p`.
    dependents: Vec<IndexSet<usize>>,
    /// All registered units ordered so every provider precedes its consumers,
    /// preserving registration order among independent units.
    topo_order: Vec<PluginId>,
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum VisitState {
    Unvisited,
    Visiting,
    Visited,
}

impl DependencyGraph {
    pub fn empty() -> Self {
        Self::default()
    }

    /// Validates unique service ownership and acyclicity across `descriptors`, returning a
    /// deterministic [`DependencyGraph`] in registration-tie-broken topological order.
    pub fn build<'a, I>(descriptors: I) -> Result<Self, TenonError>
    where
        I: IntoIterator<Item = &'a UnitDescriptor>,
    {
        let unit_list: Vec<&'a UnitDescriptor> = descriptors.into_iter().collect();
        let count = unit_list.len();

        let mut nodes = Vec::with_capacity(count);
        let mut index_by_id = IndexMap::with_capacity(count);
        let mut provider_by_service: IndexMap<ServiceKey, PluginId> = IndexMap::new();

        for (idx, desc) in unit_list.iter().enumerate() {
            if index_by_id.insert(desc.id.clone(), idx).is_some() {
                return Err(TenonError::DuplicatePlugin {
                    plugin: desc.id.clone(),
                });
            }
            nodes.push(desc.id.clone());

            for service in &desc.provides {
                if let Some(existing) = provider_by_service.get(service) {
                    return Err(TenonError::DuplicateServiceProvider {
                        service: service.clone(),
                        first: existing.clone(),
                        second: desc.id.clone(),
                    });
                }
                provider_by_service.insert(service.clone(), desc.id.clone());
            }
        }

        let mut dependencies = vec![IndexSet::new(); count];
        let mut dependents = vec![IndexSet::new(); count];

        for (u_idx, desc) in unit_list.iter().enumerate() {
            for req_key in &desc.requires {
                if let Some(provider_id) = provider_by_service.get(req_key) {
                    let p_idx = index_by_id[provider_id];
                    dependencies[u_idx].insert(p_idx);
                    dependents[p_idx].insert(u_idx);
                }
            }
        }

        let mut in_degree: Vec<usize> = dependencies.iter().map(IndexSet::len).collect();
        let mut ready: BinaryHeap<Reverse<usize>> = BinaryHeap::new();
        for (idx, &deg) in in_degree.iter().enumerate() {
            if deg == 0 {
                ready.push(Reverse(idx));
            }
        }

        let mut topo_indices = Vec::with_capacity(count);
        while let Some(Reverse(idx)) = ready.pop() {
            topo_indices.push(idx);
            for &dep_idx in &dependents[idx] {
                in_degree[dep_idx] -= 1;
                if in_degree[dep_idx] == 0 {
                    ready.push(Reverse(dep_idx));
                }
            }
        }

        if topo_indices.len() < count {
            let cycle = extract_minimal_cycle(&nodes, &dependencies);
            return Err(TenonError::DependencyCycle { cycle });
        }

        let topo_order = topo_indices
            .into_iter()
            .map(|idx| nodes[idx].clone())
            .collect();

        Ok(Self {
            nodes,
            index_by_id,
            provider_by_service,
            dependencies,
            dependents,
            topo_order,
        })
    }

    /// Topological activation order (providers strictly precede consumers).
    pub fn topo_order(&self) -> &[PluginId] {
        &self.topo_order
    }

    /// Looks up the registered provider unit of `service`, if any.
    pub fn provider_of(&self, service: &ServiceKey) -> Option<&PluginId> {
        self.provider_by_service.get(service)
    }

    /// Returns the direct upstream provider units required by `id`.
    pub fn direct_dependencies(&self, id: &PluginId) -> Vec<&PluginId> {
        let Some(&idx) = self.index_by_id.get(id) else {
            return Vec::new();
        };
        self.dependencies[idx]
            .iter()
            .map(|&dep_idx| &self.nodes[dep_idx])
            .collect()
    }

    /// Returns the direct downstream consumer units that require a service provided by `id`.
    pub fn direct_dependents(&self, id: &PluginId) -> Vec<&PluginId> {
        let Some(&idx) = self.index_by_id.get(id) else {
            return Vec::new();
        };
        self.dependents[idx]
            .iter()
            .map(|&dep_idx| &self.nodes[dep_idx])
            .collect()
    }

    /// Returns `roots` together with all transitive downstream dependents, ordered in
    /// topological order. Reversing the returned vector yields exact reverse-topological
    /// suspension order.
    pub fn transitive_dependents_topo(&self, roots: &[PluginId]) -> Vec<PluginId> {
        if self.nodes.is_empty() || roots.is_empty() {
            return Vec::new();
        }

        let mut visited = vec![false; self.nodes.len()];
        let mut stack = Vec::new();

        for root in roots {
            if let Some(&idx) = self.index_by_id.get(root)
                && !visited[idx]
            {
                visited[idx] = true;
                stack.push(idx);
            }
        }

        while let Some(curr) = stack.pop() {
            for &dep_idx in &self.dependents[curr] {
                if !visited[dep_idx] {
                    visited[dep_idx] = true;
                    stack.push(dep_idx);
                }
            }
        }

        self.topo_order
            .iter()
            .filter(|id| self.index_by_id.get(*id).is_some_and(|&idx| visited[idx]))
            .cloned()
            .collect()
    }
}

fn extract_minimal_cycle(nodes: &[PluginId], dependencies: &[IndexSet<usize>]) -> Vec<PluginId> {
    let n = nodes.len();
    let mut state = vec![VisitState::Unvisited; n];
    let mut stack = Vec::new();

    for start in 0..n {
        if state[start] == VisitState::Unvisited
            && let Some(cycle) = dfs_find_cycle(start, nodes, dependencies, &mut state, &mut stack)
        {
            return cycle;
        }
    }

    Vec::new()
}

fn dfs_find_cycle(
    u: usize,
    nodes: &[PluginId],
    dependencies: &[IndexSet<usize>],
    state: &mut [VisitState],
    stack: &mut Vec<usize>,
) -> Option<Vec<PluginId>> {
    state[u] = VisitState::Visiting;
    stack.push(u);

    for &v in &dependencies[u] {
        match state[v] {
            VisitState::Visiting => {
                let pos = stack
                    .iter()
                    .position(|&item| item == v)
                    .expect("visiting node must be on recursion stack");
                let mut cycle: Vec<PluginId> =
                    stack[pos..].iter().map(|&idx| nodes[idx].clone()).collect();
                cycle.push(nodes[v].clone());
                return Some(cycle);
            }
            VisitState::Unvisited => {
                if let Some(cycle) = dfs_find_cycle(v, nodes, dependencies, state, stack) {
                    return Some(cycle);
                }
            }
            VisitState::Visited => {}
        }
    }

    stack.pop();
    state[u] = VisitState::Visited;
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diamond_and_multihop_topological_order_and_transitive_dependents() {
        let d = UnitDescriptor::new("d", "1.0").with_requires(["svc.b", "svc.c"]);
        let b = UnitDescriptor::new("b", "1.0")
            .with_provides(["svc.b"])
            .with_requires(["svc.a"]);
        let c = UnitDescriptor::new("c", "1.0")
            .with_provides(["svc.c"])
            .with_requires(["svc.a"]);
        let a = UnitDescriptor::new("a", "1.0").with_provides(["svc.a"]);

        let graph = DependencyGraph::build([&d, &b, &c, &a]).expect("acyclic diamond");
        assert_eq!(graph.provider_of(&"svc.a".into()), Some(&"a".into()));
        assert_eq!(
            graph.direct_dependencies(&"d".into()),
            vec![&PluginId::from("b"), &PluginId::from("c")]
        );
        assert_eq!(
            graph.direct_dependents(&"a".into()),
            vec![&PluginId::from("b"), &PluginId::from("c")]
        );
        assert_eq!(
            graph.topo_order(),
            &[
                PluginId::from("a"),
                PluginId::from("b"),
                PluginId::from("c"),
                PluginId::from("d"),
            ]
        );

        assert_eq!(
            graph.transitive_dependents_topo(&["b".into()]),
            vec![PluginId::from("b"), PluginId::from("d")]
        );

        let mut rev = graph.transitive_dependents_topo(&["a".into()]);
        rev.reverse();
        assert_eq!(
            rev,
            vec![
                PluginId::from("d"),
                PluginId::from("c"),
                PluginId::from("b"),
                PluginId::from("a"),
            ]
        );
    }

    #[test]
    fn detects_three_node_cycle_and_self_cycle() {
        let x = UnitDescriptor::new("x", "1.0").with_requires(["svc.a"]);
        let a = UnitDescriptor::new("a", "1.0")
            .with_provides(["svc.a"])
            .with_requires(["svc.b"]);
        let b = UnitDescriptor::new("b", "1.0")
            .with_provides(["svc.b"])
            .with_requires(["svc.c"]);
        let c = UnitDescriptor::new("c", "1.0")
            .with_provides(["svc.c"])
            .with_requires(["svc.a"]);

        let err = DependencyGraph::build([&x, &a, &b, &c]).unwrap_err();
        assert_eq!(
            err,
            TenonError::DependencyCycle {
                cycle: vec!["a".into(), "b".into(), "c".into(), "a".into()],
            }
        );

        let self_loop = UnitDescriptor::new("self", "1.0")
            .with_provides(["svc.self"])
            .with_requires(["svc.self"]);
        let err = DependencyGraph::build([&self_loop]).unwrap_err();
        assert_eq!(
            err,
            TenonError::DependencyCycle {
                cycle: vec!["self".into(), "self".into()],
            }
        );
    }

    #[test]
    fn detects_duplicate_service_provider() {
        let p1 = UnitDescriptor::new("first", "1.0").with_provides(["svc.shared"]);
        let p2 = UnitDescriptor::new("second", "1.0").with_provides(["svc.shared"]);

        let err = DependencyGraph::build([&p1, &p2]).unwrap_err();
        assert_eq!(
            err,
            TenonError::DuplicateServiceProvider {
                service: "svc.shared".into(),
                first: "first".into(),
                second: "second".into(),
            }
        );
    }
}
