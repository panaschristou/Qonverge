use super::*;

#[test]
fn diagnostics_signature_is_explicit_tagged_binary() {
    let diagnostics = Diagnostics::default();
    let mut actual = Vec::new();
    diagnostics.append_signature(&mut actual);
    let mut expected = b"DIA1".to_vec();
    for field in [1_u8, 3, 4] {
        expected.push(field);
        expected.extend_from_slice(&0_u64.to_le_bytes());
    }
    expected.push(5);
    expected.extend_from_slice(&0_u64.to_le_bytes());

    assert_eq!(actual, expected);
}
