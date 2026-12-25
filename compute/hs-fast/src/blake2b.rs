//! Minimal RFC 7693 BLAKE2b (unkeyed, 8-byte digest) for scatter sample keys.

const IV: [u64; 8] = [
    0x6a09_e667_f3bc_c908,
    0xbb67_ae85_84ca_a73b,
    0x3c6e_f372_fe94_f82b,
    0xa54f_f53a_5f1d_36f1,
    0x510e_527f_ade6_82d1,
    0x9b05_688c_2b3e_6c1f,
    0x1f83_d9ab_fb41_bd6b,
    0x5be0_cd19_137e_2179,
];

const SIGMA: [[usize; 16]; 12] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
    [11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4],
    [7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8],
    [9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13],
    [2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9],
    [12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11],
    [13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10],
    [6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5],
    [10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0],
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
];

#[inline(always)]
fn g(v: &mut [u64; 16], a: usize, b: usize, c: usize, d: usize, x: u64, y: u64) {
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(x);
    v[d] = (v[d] ^ v[a]).rotate_right(32);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(24);
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(y);
    v[d] = (v[d] ^ v[a]).rotate_right(16);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(63);
}

fn compress(h: &mut [u64; 8], block: &[u8; 128], t: u128, last: bool) {
    let mut m = [0u64; 16];
    for (i, word) in m.iter_mut().enumerate() {
        let off = i * 8;
        *word = u64::from_le_bytes(block[off..off + 8].try_into().unwrap());
    }
    let mut v = [0u64; 16];
    v[..8].copy_from_slice(h);
    v[8..16].copy_from_slice(&IV);
    v[12] ^= t as u64;
    v[13] ^= (t >> 64) as u64;
    if last {
        v[14] = !v[14];
    }
    for s in &SIGMA {
        g(&mut v, 0, 4, 8, 12, m[s[0]], m[s[1]]);
        g(&mut v, 1, 5, 9, 13, m[s[2]], m[s[3]]);
        g(&mut v, 2, 6, 10, 14, m[s[4]], m[s[5]]);
        g(&mut v, 3, 7, 11, 15, m[s[6]], m[s[7]]);
        g(&mut v, 0, 5, 10, 15, m[s[8]], m[s[9]]);
        g(&mut v, 1, 6, 11, 12, m[s[10]], m[s[11]]);
        g(&mut v, 2, 7, 8, 13, m[s[12]], m[s[13]]);
        g(&mut v, 3, 4, 9, 14, m[s[14]], m[s[15]]);
    }
    for i in 0..8 {
        h[i] ^= v[i] ^ v[i + 8];
    }
}

/// Computes unkeyed BLAKE2b with `digest_size = 8`, matching Python
/// `int.from_bytes(hashlib.blake2b(data, digest_size=8).digest(), "big")`.
pub(crate) fn blake2b_64_be(data: &[u8]) -> u64 {
    let mut h = IV;
    // RFC 7693 parameter block: digest_len=8, key_len=0, fanout=1, depth=1.
    h[0] ^= 0x0101_0008;

    let mut offset = 0usize;
    while data.len() - offset > 128 {
        let block: &[u8; 128] = data[offset..offset + 128].try_into().unwrap();
        offset += 128;
        compress(&mut h, block, offset as u128, false);
    }

    let mut last_block = [0u8; 128];
    let rem = data.len() - offset;
    last_block[..rem].copy_from_slice(&data[offset..]);
    compress(&mut h, &last_block, data.len() as u128, true);

    u64::from_be_bytes(h[0].to_le_bytes())
}

#[cfg(test)]
mod tests {
    use super::blake2b_64_be;

    #[test]
    fn matches_python_hashlib_blake2b_digest_size_8() {
        // Verified against Python hashlib.blake2b(b, digest_size=8).digest() in big-endian u64 form.
        let b128 = vec![b'x'; 128];
        let b129 = vec![b'x'; 129];
        let b300 = vec![b'y'; 300];
        let cases: &[(&[u8], u64)] = &[
            (b"", 0xe4a6_a057_7479_b2b4),
            (b"abc", 0xd8bb_14d8_33d5_9559),
            (
                b"00000000-0000-4000-8000-000000000042",
                0x8d26_3ff0_ea52_c59b,
            ),
            (&b128, 0x901c_e374_e8e1_2402),
            (&b129, 0x18de_14b9_d8ee_a5a3),
            (&b300, 0xff49_938a_eb9a_2bf9),
        ];
        for &(input, expected) in cases {
            assert_eq!(blake2b_64_be(input), expected, "len={}", input.len());
        }
    }
}
