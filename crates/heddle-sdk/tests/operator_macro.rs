//! Compile-time behaviour of `#[operator]`: what it accepts, and the errors it
//! gives for what it does not.

#[test]
fn operator_macro() {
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
