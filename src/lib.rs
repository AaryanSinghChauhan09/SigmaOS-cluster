//! SigmaOS cluster — distributed node registry and membership.
//!
//! Tracks cluster nodes, heartbeats, and deterministic leader
//! election. Membership changes are append-only events so state can
//! be replayed; heartbeats carry logical clocks for ordering.

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Cluster errors.
#[derive(Debug, thiserror::Error)]
pub enum ClusterError {
    #[error("duplicate node id: {0}")]
    DuplicateNode(String),
    #[error("unknown node: {0}")]
    UnknownNode(String),
    #[error("node is not a member: {0}")]
    NotMember(String),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}

/// Membership state of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeState {
    /// Registered, awaiting first heartbeat.
    Joining,
    /// Heartbeats arriving within the timeout window.
    Alive,
    /// Missed heartbeats beyond the timeout.
    Suspect,
    /// Declared failed/removed.
    Dead,
}

/// A cluster node record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    pub id: String,
    pub address: String,
    pub state: NodeState,
    /// Logical clock of the last heartbeat (lamport-style).
    pub last_clock: u64,
    /// Monotonic heartbeat sequence number.
    pub last_seq: u64,
}

/// Membership event for append-only replication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MembershipEvent {
    Join {
        node: Node,
    },
    Heartbeat {
        node_id: String,
        clock: u64,
        seq: u64,
    },
    Suspect {
        node_id: String,
    },
    Dead {
        node_id: String,
    },
}

/// Cluster membership registry.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Cluster {
    pub nodes: BTreeMap<String, Node>,
    /// Append-only event log for replication/replay.
    #[serde(default)]
    pub events: Vec<MembershipEvent>,
}

impl Cluster {
    /// Register a new node.
    pub fn join(&mut self, node: Node) -> Result<(), ClusterError> {
        if self.nodes.contains_key(&node.id) {
            return Err(ClusterError::DuplicateNode(node.id));
        }
        self.events
            .push(MembershipEvent::Join { node: node.clone() });
        self.nodes.insert(node.id.clone(), node);
        Ok(())
    }

    /// Record a heartbeat; advances logical clock and sequence.
    /// Returns the node's new clock.
    pub fn heartbeat(&mut self, node_id: &str, clock: u64) -> Result<u64, ClusterError> {
        let node = self
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| ClusterError::UnknownNode(node_id.into()))?;
        // Lamport clock: max(local, remote) + 1
        node.last_clock = node.last_clock.max(clock) + 1;
        node.last_seq += 1;
        let (c, s) = (node.last_clock, node.last_seq);
        node.state = NodeState::Alive;
        self.events.push(MembershipEvent::Heartbeat {
            node_id: node_id.into(),
            clock: c,
            seq: s,
        });
        Ok(c)
    }

    /// Mark a node suspect (caller decides timeout policy).
    pub fn suspect(&mut self, node_id: &str) -> Result<(), ClusterError> {
        let node = self
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| ClusterError::UnknownNode(node_id.into()))?;
        node.state = NodeState::Suspect;
        self.events.push(MembershipEvent::Suspect {
            node_id: node_id.into(),
        });
        Ok(())
    }

    /// Remove a node from membership.
    pub fn remove(&mut self, node_id: &str) -> Result<(), ClusterError> {
        if self.nodes.remove(node_id).is_none() {
            return Err(ClusterError::UnknownNode(node_id.into()));
        }
        self.events.push(MembershipEvent::Dead {
            node_id: node_id.into(),
        });
        Ok(())
    }

    /// Deterministic leader election: lowest node id among Alive
    /// nodes wins; ties impossible (ids unique). Returns None when
    /// no node is alive.
    pub fn leader(&self) -> Option<&Node> {
        self.nodes
            .values()
            .filter(|n| n.state == NodeState::Alive)
            .min_by(|a, b| a.id.cmp(&b.id))
    }

    /// All alive node ids, sorted.
    pub fn alive_nodes(&self) -> Vec<&Node> {
        let mut v: Vec<&Node> = self
            .nodes
            .values()
            .filter(|n| n.state == NodeState::Alive)
            .collect();
        v.sort_by(|a, b| a.id.cmp(&b.id));
        v
    }

    /// Replay the event log into a fresh cluster (deterministic).
    pub fn replay(events: &[MembershipEvent]) -> Result<Self, ClusterError> {
        let mut c = Cluster::default();
        for ev in events {
            match ev {
                MembershipEvent::Join { node } => {
                    c.nodes.insert(node.id.clone(), node.clone());
                }
                MembershipEvent::Heartbeat {
                    node_id,
                    clock,
                    seq,
                } => {
                    if let Some(n) = c.nodes.get_mut(node_id) {
                        n.last_clock = n.last_clock.max(*clock) + 1;
                        n.last_seq = n.last_seq.max(*seq);
                        n.state = NodeState::Alive;
                    }
                }
                MembershipEvent::Suspect { node_id } => {
                    if let Some(n) = c.nodes.get_mut(node_id) {
                        n.state = NodeState::Suspect;
                    }
                }
                MembershipEvent::Dead { node_id } => {
                    c.nodes.remove(node_id);
                }
            }
        }
        Ok(c)
    }

    /// Serialize cluster state to JSON.
    pub fn to_json(&self) -> Result<String, ClusterError> {
        Ok(serde_json::to_string_pretty(self)?)
    }

    /// Load cluster state from JSON.
    pub fn from_json(s: &str) -> Result<Self, ClusterError> {
        Ok(serde_json::from_str(s)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str) -> Node {
        Node {
            id: id.into(),
            address: format!("{id}:9000"),
            state: NodeState::Joining,
            last_clock: 0,
            last_seq: 0,
        }
    }

    #[test]
    fn join_and_heartbeat_marks_alive() {
        // Arrange
        let mut c = Cluster::default();
        c.join(node("n1")).unwrap();
        // Act
        let clock = c.heartbeat("n1", 5).unwrap();
        // Assert
        assert_eq!(clock, 6);
        assert_eq!(c.nodes["n1"].state, NodeState::Alive);
        assert_eq!(c.nodes["n1"].last_seq, 1);
    }

    #[test]
    fn join_rejects_duplicates() {
        // Arrange
        let mut c = Cluster::default();
        c.join(node("n1")).unwrap();
        // Act & Assert
        assert!(matches!(
            c.join(node("n1")),
            Err(ClusterError::DuplicateNode(_))
        ));
    }

    #[test]
    fn heartbeat_unknown_node_fails() {
        // Arrange
        let mut c = Cluster::default();
        // Act & Assert
        assert!(matches!(
            c.heartbeat("ghost", 1),
            Err(ClusterError::UnknownNode(_))
        ));
    }

    #[test]
    fn leader_is_lowest_alive_id() {
        // Arrange
        let mut c = Cluster::default();
        for id in ["n3", "n1", "n2"] {
            c.join(node(id)).unwrap();
            c.heartbeat(id, 0).unwrap();
        }
        c.suspect("n1").unwrap();
        // Act & Assert
        assert_eq!(c.leader().unwrap().id, "n2");
        c.remove("n2").unwrap();
        assert_eq!(c.leader().unwrap().id, "n3");
    }

    #[test]
    fn leader_none_when_all_dead() {
        // Arrange
        let mut c = Cluster::default();
        c.join(node("n1")).unwrap();
        // n1 still Joining, never heartbeated
        // Act & Assert
        assert!(c.leader().is_none());
    }

    #[test]
    fn lamport_clock_takes_max() {
        // Arrange
        let mut c = Cluster::default();
        c.join(node("n1")).unwrap();
        c.heartbeat("n1", 10).unwrap();
        // Act: remote clock lower than local
        let clock = c.heartbeat("n1", 3).unwrap();
        // Assert
        assert_eq!(clock, 12);
    }

    #[test]
    fn replay_reconstructs_state() {
        // Arrange
        let mut c = Cluster::default();
        c.join(node("n1")).unwrap();
        c.join(node("n2")).unwrap();
        c.heartbeat("n1", 1).unwrap();
        c.heartbeat("n2", 2).unwrap();
        c.suspect("n2").unwrap();
        let events = c.events.clone();
        // Act
        let replayed = Cluster::replay(&events).unwrap();
        // Assert
        assert_eq!(replayed.nodes.len(), 2);
        assert_eq!(replayed.nodes["n1"].state, NodeState::Alive);
        assert_eq!(replayed.nodes["n2"].state, NodeState::Suspect);
        assert_eq!(replayed.leader().unwrap().id, "n1");
    }

    #[test]
    fn json_roundtrip() {
        // Arrange
        let mut c = Cluster::default();
        c.join(node("n1")).unwrap();
        c.heartbeat("n1", 1).unwrap();
        // Act
        let json = c.to_json().unwrap();
        let back = Cluster::from_json(&json).unwrap();
        // Assert
        assert_eq!(back.nodes.len(), 1);
        assert_eq!(back.nodes["n1"].last_clock, 2);
    }

    #[test]
    fn remove_unknown_fails() {
        // Arrange
        let mut c = Cluster::default();
        // Act & Assert
        assert!(matches!(
            c.remove("ghost"),
            Err(ClusterError::UnknownNode(_))
        ));
    }
}
