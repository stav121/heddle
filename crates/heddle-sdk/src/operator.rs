//! The `Operator` trait and the object-safe layer the runtime calls.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::redact::Secret;
use crate::{NodeRun, OperatorError, OperatorSpec};

/// What a successful operator run reports.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// The work is done.
    Success,
    /// The work is done, with a problem worth showing (recorded as
    /// "had errors").
    Warned {
        /// What went wrong.
        message: String,
    },
    /// The operator decided there was nothing to do.
    Skipped {
        /// Why nothing was done.
        reason: String,
    },
    /// A branch operator's choice of directly dependent nodes to run.
    Branch {
        /// Node ids to run; the others are skipped.
        select: Vec<String>,
    },
}

/// A named connection from `heddle.toml`, with its secrets resolved.
///
/// Plain fields (`host`, `base_url`, `path`, ...) are readable with
/// [`Connection::field`]; fields written as `{ env = ".." }` or
/// `{ file = ".." }` are [`Secret`]s, readable only with
/// [`Connection::secret`] and registered with the redactor.
#[derive(Debug, Clone)]
pub struct Connection {
    name: String,
    kind: String,
    fields: BTreeMap<String, Value>,
    secrets: BTreeMap<String, Secret>,
}

impl Connection {
    /// A connection called `name` of `kind` (`postgres`, `sqlite`, `http`).
    pub fn new(name: impl Into<String>, kind: impl Into<String>) -> Self {
        Connection {
            name: name.into(),
            kind: kind.into(),
            fields: BTreeMap::new(),
            secrets: BTreeMap::new(),
        }
    }

    /// The same connection with a plain field.
    pub fn with_field(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.fields.insert(key.into(), value.into());
        self
    }

    /// The same connection with a secret field.
    pub fn with_secret(mut self, key: impl Into<String>, value: Secret) -> Self {
        self.secrets.insert(key.into(), value);
        self
    }

    /// The name it has in `heddle.toml`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Its kind.
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// A plain field.
    pub fn field(&self, key: &str) -> Option<&Value> {
        self.fields.get(key)
    }

    /// A plain field that is a string.
    pub fn str_field(&self, key: &str) -> Option<&str> {
        self.fields.get(key).and_then(Value::as_str)
    }

    /// A secret field.
    pub fn secret(&self, key: &str) -> Option<&Secret> {
        self.secrets.get(key)
    }

    /// A field that may be written either way (for example a `url`, which is
    /// a secret when it carries a password). Treat the result as secret.
    pub fn text(&self, key: &str) -> Option<&str> {
        self.secrets
            .get(key)
            .map(Secret::expose)
            .or_else(|| self.str_field(key))
    }

    /// The non-secret fields expressions may read as `conns.<name>.<field>`:
    /// `host`, `port`, `database`, `user`.
    pub fn public_fields(&self) -> BTreeMap<&'static str, Value> {
        ["host", "port", "database", "user"]
            .into_iter()
            .filter_map(|k| self.fields.get(k).map(|v| (k, v.clone())))
            .collect()
    }
}

/// The connections bound to a node, by slot name. A node's `conn: name` binds
/// slot `default`; `conn: {slot: name}` binds named slots.
#[derive(Debug, Clone, Default)]
pub struct Connections {
    slots: BTreeMap<String, Arc<Connection>>,
}

impl Connections {
    /// No connections bound.
    pub fn none() -> Self {
        Connections::default()
    }

    /// The same set with `conn` bound to `slot`.
    pub fn with(mut self, slot: impl Into<String>, conn: Arc<Connection>) -> Self {
        self.slots.insert(slot.into(), conn);
        self
    }

    /// The connection bound to `slot`; a configuration error when there is
    /// none.
    pub fn get(&self, slot: &str) -> Result<&Connection, OperatorError> {
        self.slots.get(slot).map(Arc::as_ref).ok_or_else(|| {
            OperatorError::config(format!(
                "the node has no connection for slot '{slot}'; set `conn` on the node"
            ))
        })
    }

    /// The connection bound to `slot`, if any.
    pub fn optional(&self, slot: &str) -> Option<&Connection> {
        self.slots.get(slot).map(Arc::as_ref)
    }

    /// Whether nothing is bound.
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }
}

/// An operator: typed params, a static spec, a build step and a run.
///
/// Implement it directly when the operator does expensive set-up once per node
/// run in [`build`](Operator::build); otherwise prefer
/// [`#[operator]`](crate::operator) on an async function. Register the type
/// with [`register!`](crate::register).
#[async_trait]
pub trait Operator: Send + Sync + Sized + 'static {
    /// The node's `params`, validated by serde. The JSON Schema derived from it
    /// is what `heddle validate` checks and the operators page shows, including
    /// the field doc comments.
    type Params: DeserializeOwned + schemars::JsonSchema + Send + 'static;

    /// Kind, shape, summary and connection slots.
    fn spec() -> OperatorSpec;

    /// Build once per node run, from validated params. Keep it cheap. An error
    /// here fails the node before it is marked running.
    fn build(params: Self::Params, conns: &Connections) -> Result<Self, OperatorError>;

    /// Do the work once. May be called again for a retry of the same node run.
    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError>;
}

/// The object-safe form of an operator, which the runtime stores and calls.
/// Operator authors never implement it; [`Registry`](crate::Registry) builds it
/// from an [`Operator`].
#[async_trait]
pub trait DynOperator: Send + Sync {
    /// The operator's static description.
    fn spec(&self) -> &OperatorSpec;
    /// Run one attempt.
    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError>;
}

/// Bridges a built [`Operator`] to [`DynOperator`].
pub(crate) struct Typed<T> {
    pub(crate) spec: OperatorSpec,
    pub(crate) op: T,
}

#[async_trait]
impl<T: Operator> DynOperator for Typed<T> {
    fn spec(&self) -> &OperatorSpec {
        &self.spec
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        self.op.run(ctx).await
    }
}

/// Deserialize `params` into `T::Params` and build the operator. A params error
/// is a configuration error naming the operator kind.
pub(crate) fn build_dyn<T: Operator>(
    params: serde_json::Value,
    conns: &Connections,
) -> Result<Box<dyn DynOperator>, OperatorError> {
    let spec = T::spec();
    let params: T::Params = serde_json::from_value(params).map_err(|e| {
        OperatorError::config(format!("invalid params for operator '{}': {e}", spec.kind))
    })?;
    let op = T::build(params, conns)?;
    Ok(Box::new(Typed { spec, op }))
}
