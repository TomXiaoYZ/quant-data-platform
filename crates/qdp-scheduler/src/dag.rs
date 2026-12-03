use std::collections::{HashMap, HashSet, VecDeque};

use chrono::NaiveDate;
use qdp_core::TimestampUs;

use crate::{MarketCalendar, SchedulerError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependencyRule {
    Aligned,
    RollingWindow {
        lookback: usize,
        include_current: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeDependency {
    pub upstream_node_id: String,
    pub rule: DependencyRule,
}

#[derive(Debug, Clone)]
pub struct DagNodeSpec {
    pub node_id: String,
    pub calendar: MarketCalendar,
    pub table_fqn: Option<String>,
    pub max_attempts: u32,
    pub dependencies: Vec<NodeDependency>,
}

impl DagNodeSpec {
    pub fn new(node_id: impl Into<String>, calendar: MarketCalendar) -> Self {
        Self {
            node_id: node_id.into(),
            calendar,
            table_fqn: None,
            max_attempts: 3,
            dependencies: Vec::new(),
        }
    }
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }
    pub fn depends_on(mut self, upstream: impl Into<String>, rule: DependencyRule) -> Self {
        self.dependencies.push(NodeDependency {
            upstream_node_id: upstream.into(),
            rule,
        });
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedPartition {
    pub node_id: String,
    pub partition_key: String,
    pub ready_at: TimestampUs,
    pub max_attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedDependency {
    pub downstream_node: String,
    pub downstream_key: String,
    pub upstream_node: String,
    pub upstream_key: String,
}

#[derive(Debug, Clone)]
pub struct PlannedRun {
    pub dag_id: String,
    pub run_id: String,
    pub partitions: Vec<PlannedPartition>,
    pub dependencies: Vec<PlannedDependency>,
}

/// Validated acyclic asset DAG with topological order and partition planner.
#[derive(Debug, Clone)]
pub struct AssetDag {
    dag_id: String,
    nodes: HashMap<String, DagNodeSpec>,
    topo_order: Vec<String>,
}

impl AssetDag {
    pub fn new(dag_id: impl Into<String>, specs: Vec<DagNodeSpec>) -> Result<Self, SchedulerError> {
        let dag_id = dag_id.into();
        let dag_err = |reason: String| SchedulerError::InvalidDag {
            dag_id: dag_id.clone(),
            reason,
        };
        if dag_id.trim().is_empty() || specs.is_empty() {
            return Err(dag_err("empty dag_id or nodes".to_owned()));
        }
        let mut nodes = HashMap::with_capacity(specs.len());
        for s in specs {
            if s.node_id.trim().is_empty() || s.max_attempts < 1 || s.max_attempts > i32::MAX as u32
            {
                return Err(SchedulerError::InvalidLeaseConfig(format!(
                    "invalid node `{}`",
                    s.node_id
                )));
            }
            if nodes.insert(s.node_id.clone(), s).is_some() {
                return Err(dag_err("duplicate node_id".to_owned()));
            }
        }
        let mut indegree: HashMap<String, usize> = nodes.keys().map(|k| (k.clone(), 0)).collect();
        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        for (nid, spec) in &nodes {
            let mut seen = HashSet::new();
            for dep in &spec.dependencies {
                if !nodes.contains_key(&dep.upstream_node_id) {
                    return Err(SchedulerError::MissingUpstreamNode {
                        dag_id,
                        node_id: nid.clone(),
                        upstream: dep.upstream_node_id.clone(),
                    });
                }
                if matches!(dep.rule, DependencyRule::RollingWindow { lookback: 0, .. }) {
                    return Err(dag_err("rolling lookback must be >= 1".to_owned()));
                }
                if seen.insert(dep.upstream_node_id.clone()) {
                    *indegree.entry(nid.clone()).or_insert(0) += 1;
                    children
                        .entry(dep.upstream_node_id.clone())
                        .or_default()
                        .push(nid.clone());
                }
            }
        }
        let mut ready: Vec<_> = indegree
            .iter()
            .filter(|&(_, &d)| d == 0)
            .map(|(id, _)| id.clone())
            .collect();
        ready.sort();
        let (mut queue, mut topo_order) = (VecDeque::from(ready), Vec::with_capacity(nodes.len()));
        while let Some(cur) = queue.pop_front() {
            topo_order.push(cur.clone());
            if let Some(kids) = children.get(&cur) {
                let mut next: Vec<_> = kids
                    .iter()
                    .filter_map(|k| {
                        let d = indegree.get_mut(k)?;
                        *d -= 1;
                        (*d == 0).then(|| k.clone())
                    })
                    .collect();
                next.sort();
                queue.extend(next);
            }
        }
        if topo_order.len() != nodes.len() {
            let mut cyc: Vec<_> = indegree
                .into_iter()
                .filter(|(_, d)| *d > 0)
                .map(|(k, _)| k)
                .collect();
            cyc.sort();
            return Err(SchedulerError::CyclicDag {
                dag_id,
                cycle: cyc.join(" -> "),
            });
        }
        Ok(Self {
            dag_id,
            nodes,
            topo_order,
        })
    }

    pub fn dag_id(&self) -> &str {
        &self.dag_id
    }
    pub fn topo_order(&self) -> &[String] {
        &self.topo_order
    }
    pub fn nodes(&self) -> &HashMap<String, DagNodeSpec> {
        &self.nodes
    }

    pub fn plan_run(
        &self,
        run_id: impl Into<String>,
        start: NaiveDate,
        end: NaiveDate,
    ) -> Result<PlannedRun, SchedulerError> {
        let ranges = self
            .topo_order
            .iter()
            .map(|id| (id.clone(), (start, end)))
            .collect();
        self.plan_run_with_ranges(run_id, &ranges)
    }

    pub fn plan_run_with_ranges(
        &self,
        run_id: impl Into<String>,
        ranges: &HashMap<String, (NaiveDate, NaiveDate)>,
    ) -> Result<PlannedRun, SchedulerError> {
        let run_id = run_id.into();
        if run_id.trim().is_empty() {
            return Err(SchedulerError::InvalidDag {
                dag_id: self.dag_id.clone(),
                reason: "empty run_id".to_owned(),
            });
        }
        let (mut partitions, mut dependencies) = (Vec::new(), Vec::new());
        for node_id in &self.topo_order {
            let Some(&(start, end)) = ranges.get(node_id) else {
                continue;
            };
            let spec = &self.nodes[node_id];
            for w in spec.calendar.expand_windows(start, end)? {
                for dep in &spec.dependencies {
                    let up_cal = &self.nodes[&dep.upstream_node_id].calendar;
                    let req_keys = match dep.rule {
                        DependencyRule::Aligned => vec![w.partition_key.clone()],
                        DependencyRule::RollingWindow {
                            lookback,
                            include_current,
                        } => up_cal.lookback_keys(&w.partition_key, lookback, include_current)?,
                    };
                    for upstream_key in req_keys {
                        dependencies.push(PlannedDependency {
                            downstream_node: node_id.clone(),
                            downstream_key: w.partition_key.clone(),
                            upstream_node: dep.upstream_node_id.clone(),
                            upstream_key,
                        });
                    }
                }
                partitions.push(PlannedPartition {
                    node_id: node_id.clone(),
                    partition_key: w.partition_key,
                    ready_at: w.ready_at,
                    max_attempts: spec.max_attempts,
                });
            }
        }
        Ok(PlannedRun {
            dag_id: self.dag_id.clone(),
            run_id,
            partitions,
            dependencies,
        })
    }
}
