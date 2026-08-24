//! Built-in operators for Heddle. Currently just `shell`; `http` and `sql` land
//! in M3. Register them all into a `Registry` with [`register_all`].

use heddle_core::operator::Registry;

mod shell;

pub use shell::ShellOperator;

/// Register every built-in operator into `registry`.
pub fn register_all(registry: &mut Registry) {
    registry.register("shell", Box::new(ShellOperator::from_params));
}
