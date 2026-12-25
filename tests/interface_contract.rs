const EXPECTED: &str = include_str!("fixtures/interface-0.2.txt");

#[test]
fn outer_interface_contract() {
    if let Err(errors) = lazyview::interface::check(EXPECTED) {
        panic!("{errors}");
    }
}
