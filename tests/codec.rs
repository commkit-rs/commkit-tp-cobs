use commkit_tp_cobs::{CobsError, decode, decoded_len, encode, encoded_len, max_encoded_len};

fn reference_encode(input: &[u8]) -> Vec<u8> {
    // Independent backpatch encoder, versus the library's streaming look-ahead cursor.
    let mut out = vec![0];
    let mut code_at = 0;
    let mut code = 1u8;
    for &byte in input {
        if byte == 0 {
            out[code_at] = code;
            code_at = out.len();
            out.push(0);
            code = 1;
        } else {
            out.push(byte);
            code += 1;
            if code == 255 {
                out[code_at] = code;
                code_at = out.len();
                out.push(0);
                code = 1;
            }
        }
    }
    out[code_at] = code;
    if code == 1 && input.last().is_some_and(|&b| b != 0) {
        out.pop();
    }
    out
}
fn check(input: &[u8]) {
    let mut encoded = vec![0xcc; max_encoded_len(input.len()).unwrap()];
    let count = encode(input, &mut encoded).unwrap();
    assert_eq!(&encoded[..count], reference_encode(input));
    assert_eq!(count, encoded_len(input));
    assert!(!encoded[..count].contains(&0));
    assert_eq!(decoded_len(&encoded[..count]), Ok(input.len()));
    let mut decoded = vec![0xaa; input.len()];
    assert_eq!(decode(&encoded[..count], &mut decoded), Ok(input.len()));
    assert_eq!(decoded, input);
}
#[test]
fn known_wire_vectors() {
    for (raw, expected) in [
        (&[][..], &[1][..]),
        (&[0], &[1, 1]),
        (&[0, 0], &[1, 1, 1]),
        (&[1, 2, 3], &[4, 1, 2, 3]),
        (&[1, 0, 2, 0], &[2, 1, 2, 2, 1]),
        (&[0, 1, 0, 2], &[1, 2, 1, 2, 2]),
        (&[0xff, 0xfe], &[3, 0xff, 0xfe]),
    ] {
        let mut out = [0; 16];
        let len = encode(raw, &mut out).unwrap();
        assert_eq!(&out[..len], expected);
        check(raw);
    }
    let mut expected = vec![255];
    expected.extend([7; 254]);
    let mut encoded = [0; 256];
    assert_eq!(encode(&[7; 254], &mut encoded), Ok(255));
    assert_eq!(&encoded[..255], expected);
    expected.push(1); // Both forms of the terminal full block are valid.
    let mut decoded = [0; 254];
    assert_eq!(decode(&expected, &mut decoded), Ok(254));
    assert_eq!(decoded, [7; 254]);
}
#[test]
fn exhaustive_small_messages_and_long_run_boundaries_match_independent_encoder() {
    for len in 0..=6 {
        for mut value in 0..4usize.pow(len) {
            let mut raw = vec![0; len as usize];
            for byte in &mut raw {
                *byte = [0, 1, 254, 255][value % 4];
                value /= 4;
            }
            check(&raw);
        }
    }
    for len in [253, 254, 255, 256, 507, 508, 509, 510, 1024, 4096] {
        check(&vec![0; len]);
        check(&vec![1; len]);
        let mut raw = vec![1; len];
        raw[len - 1] = 0;
        check(&raw);
        for i in (0..len).step_by(127) {
            raw[i] = 0;
        }
        check(&raw);
    }
}
#[test]
fn malformed_and_capacity_errors_leave_destination_untouched() {
    for bad in [
        &[][..],
        &[0],
        &[3, 1],
        &[2, 0],
        &[1, 0],
        &[255, 1, 2],
        &[1, 3, 9],
    ] {
        let mut out = [0xaa; 16];
        assert_eq!(decode(bad, &mut out), Err(CobsError::MalformedFrame));
        assert_eq!(out, [0xaa; 16]);
    }
    let mut out = [0xaa; 2];
    assert!(matches!(
        encode(&[1, 2], &mut out),
        Err(CobsError::OutputTooSmall(_))
    ));
    assert_eq!(out, [0xaa; 2]);
    assert!(matches!(
        decode(&[4, 1, 2, 3], &mut out),
        Err(CobsError::OutputTooSmall(_))
    ));
    assert_eq!(out, [0xaa; 2]);
    assert_eq!(decode(&[1], &mut []), Ok(0));
    assert_eq!(max_encoded_len(usize::MAX), None);
    assert_eq!(max_encoded_len(0), Some(1));
}
