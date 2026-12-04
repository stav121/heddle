//! Static descriptions of operators.

use serde::Serialize;

/// How a node built from an operator fits into a graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NodeShape {
    /// Does work and finishes; no data streams in or out.
    Action,
    /// Selects which directly dependent nodes run.
    Branch,
}

/// A named connection an operator needs, with the connection kinds it accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ConnSlot {
    /// Slot name; a node binds a connection to it by name.
    pub name: &'static str,
    /// Connection kinds the slot accepts, for example `["postgres", "sqlite"]`.
    pub kinds: &'static [&'static str],
    /// Whether the node must bind a connection to this slot.
    pub required: bool,
}

impl ConnSlot {
    /// A slot the node must bind.
    pub const fn required(name: &'static str, kinds: &'static [&'static str]) -> Self {
        ConnSlot {
            name,
            kinds,
            required: true,
        }
    }

    /// A slot the node may leave unbound.
    pub const fn optional(name: &'static str, kinds: &'static [&'static str]) -> Self {
        ConnSlot {
            name,
            kinds,
            required: false,
        }
    }
}

/// The static description of an operator: its kind, shape, a one-line summary
/// and the connections it uses. Built with [`OperatorSpec::action`] or
/// [`OperatorSpec::branch`] so new fields can be added without breaking
/// operators.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct OperatorSpec {
    /// Unique kind, `namespace.verb` (`sql.load`), or a single word for
    /// built-ins (`shell`).
    pub kind: &'static str,
    /// How the node fits into a graph.
    pub shape: NodeShape,
    /// One line shown on the operators page.
    pub summary: &'static str,
    /// Connections the operator uses.
    pub connections: &'static [ConnSlot],
}

impl OperatorSpec {
    /// An action operator with no connections.
    pub const fn action(kind: &'static str, summary: &'static str) -> Self {
        OperatorSpec {
            kind,
            shape: NodeShape::Action,
            summary,
            connections: &[],
        }
    }

    /// A branch operator with no connections.
    pub const fn branch(kind: &'static str, summary: &'static str) -> Self {
        OperatorSpec {
            kind,
            shape: NodeShape::Branch,
            summary,
            connections: &[],
        }
    }

    /// The same spec with the given connection slots.
    pub const fn with_connections(mut self, connections: &'static [ConnSlot]) -> Self {
        self.connections = connections;
        self
    }
}
