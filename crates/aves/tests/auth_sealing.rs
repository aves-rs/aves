#![allow(unused_crate_dependencies)]

#[test]
fn auth_public_surfaces_contain_no_auth_operations() {
    let operations = aves::messages::AUTH_REQUEST_PAYLOAD_OPERATIONS;
    assert!(operations.is_empty());
}
