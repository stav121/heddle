//! Operator registration and lookup.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use crate::operator::build_dyn;
use crate::{ConnSlot, Connections, DynOperator, NodeShape, Operator, OperatorError, OperatorSpec};

/// Builds a type-erased operator from JSON params.
type BuildFn = fn(Value, &Connections) -> Result<Box<dyn DynOperator>, OperatorError>;

/// One operator's entry in the link-time registry. Created by
/// [`register!`](crate::register) and `#[operator]`; not built by hand.
pub struct OperatorRegistration {
    /// The package that registered the operator, for collision messages.
    pub crate_name: &'static str,
    spec: fn() -> OperatorSpec,
    params_schema: fn() -> Value,
    build: BuildFn,
}

impl OperatorRegistration {
    /// The registration for operator type `T`, registered by `crate_name`.
    pub const fn of<T: Operator>(crate_name: &'static str) -> Self {
        OperatorRegistration {
            crate_name,
            spec: T::spec,
            params_schema: params_schema::<T>,
            build: build_dyn::<T>,
        }
    }
}

inventory::collect!(OperatorRegistration);

fn params_schema<T: Operator>() -> Value {
    let schema = schemars::schema_for!(T::Params);
    serde_json::to_value(schema).unwrap_or(Value::Null)
}

/// Why a registry could not be assembled.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RegistryError {
    /// Two linked crates register the same kind. Fatal at start-up rather than
    /// last-wins, so the behaviour of a node never depends on link order.
    #[error("operator kind '{kind}' is registered twice, by '{first}' and by '{second}'")]
    DuplicateKind {
        /// The contested kind.
        kind: String,
        /// The crate that registered it first.
        first: String,
        /// The crate that registered it again.
        second: String,
    },
}

/// What the API and the CLI show about one operator.
#[derive(Debug, Clone, Serialize)]
pub struct OperatorInfo {
    /// The kind nodes refer to.
    pub kind: &'static str,
    /// How the node fits into a graph.
    pub shape: NodeShape,
    /// One-line description.
    pub summary: &'static str,
    /// The package that registered it.
    #[serde(rename = "crate")]
    pub crate_name: &'static str,
    /// JSON Schema of the params.
    pub params_schema: Value,
    /// The connection slots it takes.
    pub connections: &'static [ConnSlot],
}

struct Entry {
    info: OperatorInfo,
    build: BuildFn,
}

/// Every operator available to this process, by kind.
pub struct Registry {
    entries: BTreeMap<&'static str, Entry>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.entries.keys()).finish()
    }
}

impl Registry {
    /// Every operator registered by a crate linked into this binary.
    pub fn from_inventory() -> Result<Self, RegistryError> {
        Self::from_registrations(inventory::iter::<OperatorRegistration>)
    }

    /// A registry from explicit registrations; fails on a duplicate kind.
    pub fn from_registrations<'a>(
        registrations: impl IntoIterator<Item = &'a OperatorRegistration>,
    ) -> Result<Self, RegistryError> {
        let mut entries: BTreeMap<&'static str, Entry> = BTreeMap::new();
        for reg in registrations {
            let spec = (reg.spec)();
            if let Some(existing) = entries.get(spec.kind) {
                let (first, second) = if existing.info.crate_name <= reg.crate_name {
                    (existing.info.crate_name, reg.crate_name)
                } else {
                    (reg.crate_name, existing.info.crate_name)
                };
                return Err(RegistryError::DuplicateKind {
                    kind: spec.kind.to_string(),
                    first: first.to_string(),
                    second: second.to_string(),
                });
            }
            entries.insert(
                spec.kind,
                Entry {
                    info: OperatorInfo {
                        kind: spec.kind,
                        shape: spec.shape,
                        summary: spec.summary,
                        crate_name: reg.crate_name,
                        params_schema: (reg.params_schema)(),
                        connections: spec.connections,
                    },
                    build: reg.build,
                },
            );
        }
        Ok(Registry { entries })
    }

    /// Build the operator of `kind` from JSON `params`. An unknown kind or
    /// invalid params is a configuration error.
    pub fn build(
        &self,
        kind: &str,
        params: Value,
        conns: &Connections,
    ) -> Result<Arc<dyn DynOperator>, OperatorError> {
        let entry = self
            .entries
            .get(kind)
            .ok_or_else(|| OperatorError::config(format!("unknown operator kind '{kind}'")))?;
        (entry.build)(params, conns).map(Arc::from)
    }

    /// Whether `kind` is registered.
    pub fn contains(&self, kind: &str) -> bool {
        self.entries.contains_key(kind)
    }

    /// Every registered operator, sorted by kind.
    pub fn list(&self) -> impl Iterator<Item = &OperatorInfo> {
        self.entries.values().map(|e| &e.info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NodeRun, Outcome};

    macro_rules! test_operator {
        ($name:ident, $kind:literal) => {
            struct $name;

            #[async_trait::async_trait]
            impl Operator for $name {
                type Params = Params;
                fn spec() -> OperatorSpec {
                    OperatorSpec::action($kind, "test")
                }
                fn build(_: Params, _: &Connections) -> Result<Self, OperatorError> {
                    Ok($name)
                }
                async fn run(&self, _: &NodeRun) -> Result<Outcome, OperatorError> {
                    Ok(Outcome::Success)
                }
            }
        };
    }

    /// Params with a documented, required field and a defaulted one.
    #[derive(serde::Deserialize, schemars::JsonSchema)]
    #[serde(deny_unknown_fields)]
    struct Params {
        /// The size.
        #[allow(dead_code)] // read through serde and the schema only
        size: u32,
        #[serde(default)]
        #[allow(dead_code)] // read through serde and the schema only
        label: Option<String>,
    }

    test_operator!(Alpha, "t.alpha");
    test_operator!(Beta, "t.beta");
    test_operator!(AlphaAgain, "t.alpha");

    #[test]
    fn duplicate_kind_names_both_crates() {
        let a = OperatorRegistration::of::<Alpha>("crate-one");
        let b = OperatorRegistration::of::<AlphaAgain>("crate-two");
        let err = Registry::from_registrations([&b, &a]).unwrap_err();
        assert_eq!(
            err,
            RegistryError::DuplicateKind {
                kind: "t.alpha".into(),
                first: "crate-one".into(),
                second: "crate-two".into(),
            }
        );
        assert!(err.to_string().contains("'crate-one' and by 'crate-two'"));
    }

    #[test]
    fn lists_sorted_by_kind_with_schema() {
        let a = OperatorRegistration::of::<Alpha>("c");
        let b = OperatorRegistration::of::<Beta>("c");
        let registry = Registry::from_registrations([&b, &a]).unwrap();
        let kinds: Vec<_> = registry.list().map(|i| i.kind).collect();
        assert_eq!(kinds, ["t.alpha", "t.beta"]);
        let schema = &registry.list().next().unwrap().params_schema;
        assert_eq!(schema["properties"]["size"]["description"], "The size.");
        assert_eq!(schema["required"], serde_json::json!(["size"]));
    }

    #[test]
    fn build_validates_params_and_kind() {
        let a = OperatorRegistration::of::<Alpha>("c");
        let registry = Registry::from_registrations([&a]).unwrap();
        let none = Connections::none();

        assert!(registry
            .build("t.alpha", serde_json::json!({ "size": 1 }), &none)
            .is_ok());

        let unknown = registry
            .build("t.nope", serde_json::json!({}), &none)
            .err()
            .unwrap();
        assert_eq!(
            unknown,
            OperatorError::config("unknown operator kind 't.nope'")
        );

        for bad in [
            serde_json::json!({}),
            serde_json::json!({ "size": "big" }),
            serde_json::json!({ "size": 1, "extra": true }),
        ] {
            let err = registry.build("t.alpha", bad.clone(), &none).err().unwrap();
            assert!(
                matches!(&err, OperatorError::Config(m) if m.starts_with("invalid params for operator 't.alpha'")),
                "{bad}: {err:?}"
            );
        }
    }

    #[test]
    fn a_missing_slot_is_a_config_error() {
        let err = Connections::none().get("default").unwrap_err();
        assert!(matches!(err, OperatorError::Config(_)));
        let conns = Connections::none().with(
            "default",
            std::sync::Arc::new(crate::Connection::new("db", "sqlite").with_field("path", "x.db")),
        );
        assert_eq!(
            conns.get("default").unwrap().str_field("path"),
            Some("x.db")
        );
        assert!(conns.optional("other").is_none());
    }
}
