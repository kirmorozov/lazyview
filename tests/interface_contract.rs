use std::collections::BTreeMap;

const EXPECTED: &str = include_str!("fixtures/interface-0.2.txt");

fn items(text: &str) -> BTreeMap<(String, String), String> {
    let mut result = BTreeMap::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        let mut fields = line.splitn(3, '|');
        let kind = fields.next().expect("interface item kind");
        let name = fields.next().expect("interface item name");
        let detail = fields.next().expect("interface item type/default");
        assert!(!detail.is_empty(), "missing interface type/default: {line}");
        let key = (kind.to_string(), name.to_string());
        assert!(
            result.insert(key.clone(), line.to_string()).is_none(),
            "duplicate interface item {key:?}: {line}"
        );
    }
    result
}

#[test]
fn outer_interface_contract() {
    let current = lazyview::interface::lines();
    let expected = items(EXPECTED);
    if expected.is_empty() {
        panic!("empty interface fixture; current surface:\n{}", current.join("\n"));
    }
    let current = items(&current.join("\n"));
    let mut errors = Vec::new();
    for (key, wanted) in &expected {
        match current.get(key) {
            None => errors.push(format!(
                "breaking: only in 0.3.0; or restore it: {key:?} expected {wanted}"
            )),
            Some(found) if found != wanted => errors.push(format!(
                "breaking: only in 0.3.0; or restore it: {key:?}: expected {wanted}; found {found}"
            )),
            _ => {}
        }
    }
    for (key, found) in &current {
        if !expected.contains_key(key) {
            errors.push(format!(
                "additive: add this line to tests/fixtures/interface-0.2.txt: {key:?} {found}"
            ));
        }
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}
