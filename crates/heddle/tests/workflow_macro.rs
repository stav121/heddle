//! Compile-time behaviour of `#[heddle::step]` and `#[heddle::workflow]`:
//! what they accept, and the errors they give for what the macro can check.

#[test]
fn workflow_macros() {
    // The expected compiler messages are written against current stable and
    // change between Rust versions, so the minimum-version CI job, which runs
    // an older compiler, skips these cases.
    if std::env::var_os("HEDDLE_SKIP_UI_TESTS").is_some() {
        return;
    }
    let t = trybuild::TestCases::new();
    t.pass("tests/ui/pass_*.rs");
    t.compile_fail("tests/ui/fail_*.rs");
}
