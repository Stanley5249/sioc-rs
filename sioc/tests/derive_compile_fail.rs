//! Compile errors a user sees when a derive is misused, checked against the
//! `.stderr` snapshots in `tests/ui`. Compiler upgrades can change the
//! wording, so refresh the snapshots with `TRYBUILD=overwrite` and review the
//! diff.

#[test]
fn misused_derives_point_at_the_mistake() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/ui/*.rs");
}
