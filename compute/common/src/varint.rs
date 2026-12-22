pub fn put(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub fn get(blob: &[u8], at: &mut usize, canonical: bool) -> Option<u64> {
    if let Some(&b) = blob.get(*at).filter(|&&b| b < 0x80) {
        *at += 1;
        return Some(u64::from(b));
    }
    get_long(blob, at, canonical)
}

fn get_long(blob: &[u8], at: &mut usize, canonical: bool) -> Option<u64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let b = *blob.get(*at)?;
        *at += 1;
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            if canonical && ((shift > 0 && b == 0) || (shift == 63 && b > 1)) {
                return None;
            }
            return Some(v);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const VARINT_TABLE: [(u64, &[u8]); 5] = [
        (0, &[0x00]),
        (127, &[0x7f]),
        (128, &[0x80, 0x01]),
        (
            1 << 63,
            &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
        ),
        (
            u64::MAX,
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
        ),
    ];

    /// `(bytes, lenient value, canonical value, bytes consumed)`.
    type Malformed = (Vec<u8>, Option<u64>, Option<u64>, usize);

    fn varint_malformed() -> Vec<Malformed> {
        let mut eleven = vec![0x80; 10];
        eleven.push(0x00);
        let mut top = vec![0xff; 9];
        top.push(0x7f);
        vec![
            (vec![], None, None, 0),
            (vec![0x80], None, None, 1),
            (vec![0xff, 0xff], None, None, 2),
            (eleven, None, None, 10),
            (vec![0x80, 0x00], Some(0), None, 2),
            (vec![0xff, 0x00], Some(127), None, 2),
            (top, Some(u64::MAX), None, 10),
        ]
    }

    #[test]
    fn varint_encodes_the_wire_table() {
        for (value, bytes) in VARINT_TABLE {
            let mut out = vec![0xaa];
            put(&mut out, value);
            assert_eq!(&out[1..], bytes, "{value}");
        }
    }

    #[test]
    fn varint_decodes_the_wire_table() {
        for (value, bytes) in VARINT_TABLE {
            let mut at = 0;
            assert_eq!(get(bytes, &mut at, false), Some(value));
            assert_eq!(at, bytes.len());
            let mut at = 0;
            assert_eq!(get(bytes, &mut at, true), Some(value));
            assert_eq!(at, bytes.len());
        }
        for (bytes, lenient, canonical, consumed) in varint_malformed() {
            let mut at = 0;
            assert_eq!(get(&bytes, &mut at, false), lenient, "{bytes:?}");
            assert_eq!(at, consumed, "{bytes:?}");
            let mut at = 0;
            assert_eq!(get(&bytes, &mut at, true), canonical, "{bytes:?}");
        }
    }
}
