use std::collections::{HashMap, HashSet};
use std::hash::Hash;

/// 有向边 `(from, to)` 表示 from 依赖 to 完成后才能开始。
/// 存在环时返回 true。任务步骤在写入依赖前必须调用它。
pub fn has_cycle<T>(edges: &[(T, T)]) -> bool
where
    T: Eq + Hash + Clone,
{
    let mut adjacent: HashMap<T, Vec<T>> = HashMap::new();
    let mut nodes: HashSet<T> = HashSet::new();
    for (from, to) in edges {
        adjacent.entry(from.clone()).or_default().push(to.clone());
        nodes.insert(from.clone());
        nodes.insert(to.clone());
    }

    let mut visiting = HashSet::new();
    let mut visited = HashSet::new();
    for node in nodes {
        if walk(&node, &adjacent, &mut visiting, &mut visited) {
            return true;
        }
    }
    false
}

fn walk<T>(
    node: &T,
    adjacent: &HashMap<T, Vec<T>>,
    visiting: &mut HashSet<T>,
    visited: &mut HashSet<T>,
) -> bool
where
    T: Eq + Hash + Clone,
{
    if visited.contains(node) {
        return false;
    }
    if !visiting.insert(node.clone()) {
        return true;
    }
    if let Some(next) = adjacent.get(node) {
        for child in next {
            if walk(child, adjacent, visiting, visited) {
                return true;
            }
        }
    }
    visiting.remove(node);
    visited.insert(node.clone());
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_a_cycle_and_accepts_a_dag() {
        assert!(!has_cycle(&[("a", "b"), ("b", "c")]));
        assert!(has_cycle(&[("a", "b"), ("b", "c"), ("c", "a")]));
        assert!(has_cycle(&[("a", "a")]));
        assert!(!has_cycle::<&str>(&[]));
    }
}
