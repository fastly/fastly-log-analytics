//! Mergeable latency histograms for summaries: [`BUCKETS`] log-spaced buckets over
//! `[100 µs, 60 s)` (~2% wide, matching DDSketch `GAMMA = 1.02` so interior quantiles read
//! at a bucket's geometric middle are within ~1%, and exact `rank == 1` / `rank == n` read
//! the exact `min` / `max`), plus underflow and overflow counts. Values are integer microseconds.
//! Merging adds counts, so any split of the rows merges to the same histogram.
//!
//! V2 blob: `[2, varint under, varint over, zigzag min, zigzag max, (varint bucket, varint count)...]`
//! V3 blob: `[3, varint under, varint over, zigzag min, zigzag max, (zigzag slot, varint count)...]`
//! V4 blob: `[4, f64le under, f64le over, zigzag min, zigzag max, (zigzag slot, f64le count)...]`
//! Legacy blobs decoded on read: V1 (`u8` bucket index), V2, and V3, with buckets ascending and
//! only non-zero ones present; an empty histogram is not written.
//! `frontend/lib/cloud-engine/dashboard/histogram.ts` shares the wire format.

use compute_common::varint;
use std::cell::RefCell;

thread_local! {
    #[allow(clippy::vec_box)]
    static COUNTS_POOL: RefCell<Vec<Box<[u32; BUCKETS]>>> = RefCell::new(Vec::with_capacity(32));
}

pub const VERSION: u8 = 2;
pub const VERSION_V3: u8 = 3;
pub const VERSION_V4: u8 = 4;
pub const BUCKETS: usize = 672;
const VERSION_V1: u8 = 1;
const BUCKETS_V1: usize = 128;

/// Legacy v1 bounds: `round(100 * 600000^(i / 128))` µs, decoded on read for backward compatibility.
const BOUNDS_V1: [i64; BUCKETS_V1 + 1] = [
    100, 111, 123, 137, 152, 168, 187, 207, 230, 255, 283, 314, 348, 386, 429, 475, 528, 585, 649,
    721, 800, 887, 984, 1092, 1212, 1344, 1492, 1655, 1836, 2038, 2261, 2508, 2783, 3088, 3426,
    3802, 4218, 4680, 5193, 5761, 6393, 7093, 7870, 8732, 9688, 10749, 11927, 13233, 14683, 16291,
    18076, 20055, 22252, 24690, 27394, 30395, 33724, 37418, 41517, 46065, 51110, 56709, 62920,
    69813, 77460, 85944, 95358, 105804, 117393, 130252, 144520, 160350, 177914, 197402, 219025,
    243016, 269636, 299171, 331941, 368301, 408643, 453405, 503070, 558174, 619315, 687153, 762422,
    845935, 938597, 1041408, 1155480, 1282048, 1422480, 1578294, 1751176, 1942995, 2155825,
    2391967, 2653976, 2944685, 3267237, 3625121, 4022206, 4462786, 4951627, 5494013, 6095811,
    6763528, 7504385, 8326393, 9238442, 10250393, 11373191, 12618977, 14001223, 15534875, 17236519,
    19124557, 21219404, 23543715, 26122624, 28984019, 32158843, 35681427, 39589865, 43926422,
    48737993, 54076608, 60000000,
];

/// Bucket `i` holds `[BOUNDS[i], BOUNDS[i + 1])`: `round(100 * 600000^(i / 672))` µs.
pub const BOUNDS: [i64; BUCKETS + 1] = [
    100, 102, 104, 106, 108, 110, 113, 115, 117, 120, 122, 124, 127, 129, 132, 135, 137, 140, 143,
    146, 149, 152, 155, 158, 161, 164, 167, 171, 174, 178, 181, 185, 188, 192, 196, 200, 204, 208,
    212, 216, 221, 225, 230, 234, 239, 244, 249, 254, 259, 264, 269, 274, 280, 286, 291, 297, 303,
    309, 315, 322, 328, 335, 341, 348, 355, 362, 369, 377, 384, 392, 400, 408, 416, 424, 433, 441,
    450, 459, 468, 478, 487, 497, 507, 517, 528, 538, 549, 560, 571, 582, 594, 606, 618, 630, 643,
    656, 669, 682, 696, 710, 724, 739, 753, 768, 784, 800, 816, 832, 848, 865, 883, 900, 918, 937,
    955, 975, 994, 1014, 1034, 1055, 1076, 1098, 1119, 1142, 1165, 1188, 1212, 1236, 1261, 1286,
    1312, 1338, 1365, 1392, 1420, 1448, 1477, 1507, 1537, 1567, 1599, 1631, 1663, 1697, 1731, 1765,
    1800, 1836, 1873, 1911, 1949, 1988, 2028, 2068, 2109, 2152, 2195, 2238, 2283, 2329, 2375, 2423,
    2471, 2521, 2571, 2623, 2675, 2729, 2783, 2839, 2896, 2953, 3013, 3073, 3134, 3197, 3261, 3326,
    3393, 3460, 3530, 3600, 3672, 3746, 3820, 3897, 3975, 4054, 4135, 4218, 4302, 4388, 4476, 4566,
    4657, 4750, 4845, 4942, 5041, 5141, 5244, 5349, 5456, 5565, 5677, 5790, 5906, 6024, 6144, 6267,
    6393, 6520, 6651, 6784, 6919, 7058, 7199, 7343, 7490, 7639, 7792, 7948, 8107, 8269, 8434, 8603,
    8775, 8950, 9129, 9312, 9498, 9688, 9882, 10079, 10281, 10487, 10696, 10910, 11128, 11351,
    11578, 11809, 12045, 12286, 12532, 12783, 13038, 13299, 13565, 13836, 14113, 14395, 14683,
    14976, 15276, 15581, 15893, 16211, 16535, 16865, 17203, 17547, 17897, 18255, 18620, 18993,
    19372, 19760, 20155, 20558, 20969, 21388, 21816, 22252, 22697, 23151, 23614, 24086, 24568,
    25059, 25560, 26071, 26593, 27124, 27667, 28220, 28784, 29360, 29947, 30546, 31156, 31779,
    32415, 33063, 33724, 34399, 35086, 35788, 36504, 37233, 37978, 38737, 39512, 40302, 41108,
    41930, 42768, 43624, 44496, 45386, 46293, 47219, 48163, 49126, 50108, 51110, 52132, 53175,
    54238, 55323, 56429, 57557, 58708, 59882, 61079, 62301, 63546, 64817, 66113, 67435, 68784,
    70159, 71562, 72993, 74452, 75941, 77460, 79009, 80588, 82200, 83843, 85520, 87230, 88974,
    90753, 92568, 94419, 96307, 98233, 100197, 102201, 104244, 106329, 108455, 110624, 112836,
    115092, 117393, 119741, 122135, 124577, 127068, 129609, 132201, 134844, 137540, 140291, 143096,
    145957, 148876, 151853, 154889, 157986, 161145, 164368, 167654, 171007, 174426, 177914, 181472,
    185100, 188801, 192577, 196427, 200355, 204362, 208448, 212616, 216867, 221204, 225627, 230139,
    234741, 239434, 244222, 249106, 254087, 259167, 264350, 269636, 275027, 280527, 286136, 291858,
    297694, 303646, 309718, 315911, 322228, 328671, 335243, 341947, 348784, 355759, 362872, 370128,
    377529, 385078, 392778, 400632, 408643, 416815, 425149, 433650, 442322, 451166, 460188, 469390,
    478776, 488349, 498114, 508074, 518234, 528596, 539166, 549947, 560944, 572161, 583602, 595271,
    607174, 619315, 631699, 644330, 657214, 670356, 683760, 697433, 711379, 725603, 740112, 754912,
    770007, 785404, 801109, 817128, 833467, 850133, 867132, 884471, 902157, 920196, 938597, 957365,
    976508, 996034, 1015951, 1036266, 1056987, 1078122, 1099680, 1121670, 1144098, 1166976,
    1190310, 1214112, 1238389, 1263152, 1288410, 1314173, 1340451, 1367254, 1394594, 1422480,
    1450924, 1479937, 1509529, 1539714, 1570502, 1601905, 1633937, 1666609, 1699934, 1733926,
    1768598, 1803962, 1840034, 1876828, 1914356, 1952636, 1991681, 2031506, 2072128, 2113562,
    2155825, 2198932, 2242902, 2287751, 2333497, 2380157, 2427751, 2476296, 2525812, 2576318,
    2627833, 2680379, 2733976, 2788644, 2844406, 2901283, 2959296, 3018470, 3078827, 3140391,
    3203186, 3267237, 3332569, 3399206, 3467177, 3536506, 3607222, 3679352, 3752924, 3827967,
    3904511, 3982585, 4062221, 4143448, 4226301, 4310809, 4397008, 4484930, 4574611, 4666084,
    4759387, 4854555, 4951627, 5050639, 5151631, 5254643, 5359714, 5466887, 5576202, 5687704,
    5801435, 5917440, 6035764, 6156455, 6279559, 6405125, 6533201, 6663839, 6797088, 6933003,
    7071634, 7213038, 7357270, 7504385, 7654442, 7807500, 7963618, 8122858, 8285282, 8450954,
    8619939, 8792303, 8968113, 9147439, 9330350, 9516919, 9707219, 9901324, 10099310, 10301255,
    10507238, 10717340, 10931644, 11150232, 11373191, 11600609, 11832574, 12069177, 12310512,
    12556672, 12807754, 13063857, 13325081, 13591528, 13863304, 14140513, 14423266, 14711673,
    15005846, 15305902, 15611958, 15924134, 16242552, 16567336, 16898616, 17236519, 17581180,
    17932732, 18291313, 18657065, 19030131, 19410656, 19798790, 20194685, 20598497, 21010383,
    21430505, 21859028, 22296119, 22741951, 23196698, 23660537, 24133652, 24616226, 25108451,
    25610518, 26122624, 26644970, 27177761, 27721206, 28275517, 28840912, 29417613, 30005846,
    30605841, 31217833, 31842063, 32478774, 33128218, 33790647, 34466323, 35155509, 35858476,
    36575500, 37306861, 38052846, 38813748, 39589865, 40381501, 41188967, 42012579, 42852660,
    43709538, 44583551, 45475041, 46384357, 47311855, 48257900, 49222861, 50207118, 51211056,
    52235069, 53279558, 54344932, 55431610, 56540017, 57670587, 58823764, 60000000,
];
const UNDER: i16 = i16::MAX - 1;
const OVER: i16 = i16::MAX;
/// `min`/`max` are clamped to `±LIMIT` so their zigzag fits a JS number exactly; slots are not.
const LIMIT: i64 = (1 << 52) - 1;
pub(crate) const DENSE_PROMOTE_AT: usize = 16;
pub(crate) const DENSE_PROMOTE_MIN_COUNT: u32 = 64;

const SLOT_LUT_LEN: usize = 20 * 64;

const fn build_slot_lut() -> [u16; SLOT_LUT_LEN] {
    let mut lut = [0u16; SLOT_LUT_LEN];
    let mut msb = 6u32;
    while msb <= 25 {
        let shift = msb - 6;
        let step = 1u64 << shift;
        let mut sub = 0u64;
        while sub < 64 {
            let v_lo = (1u64 << msb) | (sub << shift);
            let v_hi = v_lo + step - 1;
            if v_hi >= 100 && v_lo < 60_000_000 {
                let lo = if v_lo < 100 { 100 } else { v_lo as i64 };
                let hi = if v_hi >= 60_000_000 {
                    59_999_999
                } else {
                    v_hi as i64
                };
                let mut idx = 0usize;
                while idx + 1 < BUCKETS && BOUNDS[idx + 1] <= lo {
                    idx += 1;
                }
                assert!(BOUNDS[idx] <= lo);
                assert!(idx + 2 > BUCKETS || hi < BOUNDS[idx + 2]);
                lut[((msb - 6) as usize) * 64 + sub as usize] = idx as u16;
            }
            sub += 1;
        }
        msb += 1;
    }
    lut
}

const SLOT_LUT: [u16; SLOT_LUT_LEN] = build_slot_lut();

pub fn slot(v: i64) -> i16 {
    if v <= 0 {
        return UNDER;
    }
    if v < 100 {
        return ((((v as f64) / 100.0).ln() / 600_000_f64.ln()) * BUCKETS as f64)
            .floor()
            .clamp(i64::from(i16::MIN) as f64, -1.0) as i16;
    }
    if v >= 60_000_000 {
        return ((((v as f64) / 100.0).ln() / 600_000_f64.ln()) * BUCKETS as f64)
            .floor()
            .clamp(BUCKETS as f64, f64::from(UNDER - 1)) as i16;
    }
    let vu = v as u64;
    let msb = 63 - vu.leading_zeros();
    let sub = (vu >> (msb - 6)) & 63;
    let mut idx = SLOT_LUT[((msb - 6) as usize) * 64 + sub as usize] as usize;
    if idx + 1 < BUCKETS && v >= BOUNDS[idx + 1] {
        idx += 1;
    }
    idx as i16
}

pub fn bucket_midpoint(s: i16) -> f64 {
    if (0..BUCKETS as i16).contains(&s) {
        let j = s as usize;
        return ((BOUNDS[j] as f64) * (BOUNDS[j + 1] as f64)).sqrt();
    }
    100.0 * 600_000_f64.powf((f64::from(s) + 0.5) / BUCKETS as f64)
}

/// One non-zero log-spaced histogram bucket: 2-byte slot plus 48-bit saturating count (`8` bytes total).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bucket {
    slot: i16,
    c0: u16,
    c1: u16,
    c2: u16,
}

const MAX_BUCKET_COUNT: u64 = (1u64 << 48) - 1;

impl Bucket {
    const ZERO: Self = Self {
        slot: 0,
        c0: 0,
        c1: 0,
        c2: 0,
    };

    #[inline]
    pub fn new(slot: i16, count: u64) -> Self {
        let c = count.min(MAX_BUCKET_COUNT);
        Self {
            slot,
            c0: c as u16,
            c1: (c >> 16) as u16,
            c2: (c >> 32) as u16,
        }
    }

    #[inline]
    pub fn slot(self) -> i16 {
        self.slot
    }

    #[inline]
    pub fn count(self) -> u64 {
        u64::from(self.c0) | (u64::from(self.c1) << 16) | (u64::from(self.c2) << 32)
    }

    #[inline]
    fn add_saturating(&mut self, n: u64) {
        let sum = self.count().saturating_add(n).min(MAX_BUCKET_COUNT);
        self.c0 = sum as u16;
        self.c1 = (sum >> 16) as u16;
        self.c2 = (sum >> 32) as u16;
    }
}

#[inline]
fn grow_buckets(buckets: &mut Vec<Bucket>, min_cap: usize) {
    if min_cap <= buckets.capacity() {
        return;
    }
    let doubled = buckets.capacity().saturating_mul(2).max(4);
    let target = doubled.max(min_cap);
    if target > BUCKETS {
        buckets.reserve_exact(
            BUCKETS
                .saturating_sub(buckets.len())
                .max(min_cap - buckets.len()),
        );
    } else {
        buckets.reserve_exact(target - buckets.len());
    }
}

pub(super) enum DecodedHist<'a> {
    Forward(&'a [u8]),
    Decoded(Hist),
}

#[inline]
fn norm_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0.0f64.to_bits()
    } else {
        v.to_bits()
    }
}

#[inline]
fn is_canonical_nonneg_f64(bytes: [u8; 8]) -> Option<f64> {
    let v = f64::from_le_bytes(bytes);
    if !v.is_finite() || v < 0.0 || v.to_bits() == (-0.0f64).to_bits() {
        return None;
    }
    Some(v)
}

#[inline]
fn read_f64_le(blob: &[u8], at: &mut usize) -> Option<f64> {
    let end = at.checked_add(8)?;
    let slice: [u8; 8] = blob.get(*at..end)?.try_into().ok()?;
    *at = end;
    let v = f64::from_le_bytes(slice);
    v.is_finite().then_some(v)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HistFrac {
    /// Canonical IEEE 754 `f64` bits (`-0.0` normalized to `+0.0`).
    under: u64,
    over: u64,
    /// Ascending `(slot, count_bits)` with `slot < UNDER` and finite `count > 0.0`.
    buckets: Vec<(i16, u64)>,
}

impl HistFrac {
    fn from_raw(under: u64, over: u64, buckets: &[Bucket]) -> Self {
        Self {
            under: norm_f64_bits(under as f64),
            over: norm_f64_bits(over as f64),
            buckets: buckets
                .iter()
                .filter_map(|b| {
                    let c = b.count();
                    (c > 0).then_some((b.slot(), norm_f64_bits(c as f64)))
                })
                .collect(),
        }
    }

    #[inline]
    fn under_f(&self) -> f64 {
        f64::from_bits(self.under)
    }

    #[inline]
    fn over_f(&self) -> f64 {
        f64::from_bits(self.over)
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.under_f() == 0.0 && self.over_f() == 0.0 && self.buckets.is_empty()
    }

    #[inline]
    fn count_f64(&self) -> f64 {
        self.buckets
            .iter()
            .fold(self.under_f() + self.over_f(), |a, &(_, bits)| {
                a + f64::from_bits(bits)
            })
    }

    #[inline]
    fn add_count(&mut self, s: i16, w: f64) {
        match s {
            UNDER => self.under = norm_f64_bits(self.under_f() + w),
            OVER => self.over = norm_f64_bits(self.over_f() + w),
            _ => match self.buckets.binary_search_by_key(&s, |&(slot, _)| slot) {
                Ok(at) => {
                    let next = f64::from_bits(self.buckets[at].1) + w;
                    self.buckets[at].1 = norm_f64_bits(next);
                }
                Err(at) => self.buckets.insert(at, (s, norm_f64_bits(w))),
            },
        }
    }

    fn merge_parts(&mut self, under: f64, over: f64, theirs: &[(i16, u64)]) {
        self.under = norm_f64_bits(self.under_f() + under);
        self.over = norm_f64_bits(self.over_f() + over);
        if theirs.is_empty() {
            return;
        }
        let mut merged = Vec::with_capacity(self.buckets.len() + theirs.len());
        let (mut i, mut j) = (0usize, 0usize);
        while i < self.buckets.len() && j < theirs.len() {
            let (sa, ba) = self.buckets[i];
            let (sb, bb) = theirs[j];
            match sa.cmp(&sb) {
                std::cmp::Ordering::Less => {
                    merged.push((sa, ba));
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    merged.push((sb, bb));
                    j += 1;
                }
                std::cmp::Ordering::Equal => {
                    merged.push((sa, norm_f64_bits(f64::from_bits(ba) + f64::from_bits(bb))));
                    i += 1;
                    j += 1;
                }
            }
        }
        merged.extend_from_slice(&self.buckets[i..]);
        merged.extend_from_slice(&theirs[j..]);
        self.buckets = merged;
    }

    fn encode_into(&self, min: i64, max: i64, out: &mut Vec<u8>) -> bool {
        if self.is_empty() {
            return false;
        }
        out.reserve(1 + 16 + 20 + self.buckets.len() * 10);
        out.push(VERSION_V4);
        out.extend_from_slice(&self.under_f().to_le_bytes());
        out.extend_from_slice(&self.over_f().to_le_bytes());
        varint::put(out, zigzag(min));
        varint::put(out, zigzag(max));
        for &(slot, bits) in &self.buckets {
            varint::put(out, zigzag(i64::from(slot)));
            out.extend_from_slice(&f64::from_bits(bits).to_le_bytes());
        }
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RawHist {
    under: u64,
    over: u64,
    min: i64,
    max: i64,
    buckets: Vec<Bucket>,
}

impl Default for RawHist {
    fn default() -> Self {
        Self {
            under: 0,
            over: 0,
            min: i64::MAX,
            max: i64::MIN,
            buckets: Vec::new(),
        }
    }
}

impl RawHist {
    #[inline]
    pub(crate) fn buckets_len(&self) -> usize {
        self.buckets.len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.under == 0 && self.over == 0 && self.buckets.is_empty()
    }

    #[inline]
    fn count(&self) -> u64 {
        self.buckets
            .iter()
            .fold(self.under.saturating_add(self.over), |a, b| {
                a.saturating_add(b.count())
            })
    }

    #[inline]
    pub(super) fn add_slot(&mut self, v: i64, s: i16) {
        let v = v.clamp(-LIMIT, LIMIT);
        self.min = self.min.min(v);
        self.max = self.max.max(v);
        self.add_count(s, 1);
    }

    #[inline]
    fn add_count(&mut self, s: i16, n: u64) {
        match s {
            UNDER => self.under = self.under.saturating_add(n),
            OVER => self.over = self.over.saturating_add(n),
            _ => match self.buckets.binary_search_by_key(&s, |b| b.slot()) {
                Ok(at) => self.buckets[at].add_saturating(n),
                Err(at) => {
                    let next_len = self.buckets.len() + 1;
                    grow_buckets(&mut self.buckets, next_len);
                    self.buckets.insert(at, Bucket::new(s, n));
                }
            },
        }
    }

    #[inline]
    fn can_add_count_exact(&self, s: i16, n: u64) -> bool {
        match s {
            UNDER => self.under.checked_add(n).is_some(),
            OVER => self.over.checked_add(n).is_some(),
            _ => match self.buckets.binary_search_by_key(&s, |b| b.slot()) {
                Ok(at) => self.buckets[at].count().saturating_add(n) <= MAX_BUCKET_COUNT,
                Err(_) => n <= MAX_BUCKET_COUNT,
            },
        }
    }

    fn merge_parts(&mut self, [under, over]: [u64; 2], [min, max]: [i64; 2], theirs: &[Bucket]) {
        self.min = self.min.min(min);
        self.max = self.max.max(max);
        self.under = self.under.saturating_add(under);
        self.over = self.over.saturating_add(over);
        let mine = &self.buckets;
        let (mut a, mut fresh) = (0, 0);
        for b in theirs {
            let s = b.slot();
            while a < mine.len() && mine[a].slot() < s {
                a += 1;
            }
            if a == mine.len() || mine[a].slot() != s {
                fresh += 1;
            }
        }
        let (mut a, mut b) = (self.buckets.len(), theirs.len());
        let target = a + fresh;
        grow_buckets(&mut self.buckets, target);
        self.buckets.resize(target, Bucket::ZERO);
        let mut at = self.buckets.len();
        while b > 0 {
            at -= 1;
            let mut y = theirs[b - 1];
            match a.checked_sub(1).map(|i| self.buckets[i]) {
                Some(x) if x.slot() > y.slot() => {
                    self.buckets[at] = x;
                    a -= 1;
                }
                Some(x) if x.slot() == y.slot() => {
                    y.add_saturating(x.count());
                    self.buckets[at] = y;
                    a -= 1;
                    b -= 1;
                }
                _ => {
                    self.buckets[at] = y;
                    b -= 1;
                }
            }
        }
    }

    fn merge_dense(&mut self, other: &DenseHist) {
        if other.is_empty() {
            return;
        }
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        self.under = self.under.saturating_add(other.under);
        self.over = self.over.saturating_add(other.over);
        let mine = &self.buckets;
        let (mut a, mut fresh) = (0, 0);
        other.for_each_bucket(|s, _| {
            while a < mine.len() && mine[a].slot() < s {
                a += 1;
            }
            if a == mine.len() || mine[a].slot() != s {
                fresh += 1;
            }
        });
        let mut a = self.buckets.len();
        let target = a + fresh;
        grow_buckets(&mut self.buckets, target);
        self.buckets.resize(target, Bucket::ZERO);
        let mut at = self.buckets.len();
        other.for_each_bucket_rev(|s, total| {
            let mut y = Bucket::new(s, total);
            while a > 0 && self.buckets[a - 1].slot() > s {
                at -= 1;
                a -= 1;
                if at != a {
                    self.buckets[at] = self.buckets[a];
                }
            }
            at -= 1;
            if a > 0 && self.buckets[a - 1].slot() == s {
                a -= 1;
                y.add_saturating(self.buckets[a].count());
            }
            self.buckets[at] = y;
        });
    }

    fn encode_into(&self, out: &mut Vec<u8>) -> bool {
        if self.is_empty() {
            return false;
        }
        out.reserve(12 + self.buckets.len() * 4);
        out.push(VERSION_V3);
        varint::put(out, self.under);
        varint::put(out, self.over);
        varint::put(out, zigzag(self.min));
        varint::put(out, zigzag(self.max));
        for b in &self.buckets {
            varint::put(out, zigzag(i64::from(b.slot())));
            varint::put(out, b.count());
        }
        true
    }

    fn into_hist(self) -> Hist {
        Hist {
            under: self.under,
            over: self.over,
            min: self.min,
            max: self.max,
            buckets: self.buckets,
            frac: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hist {
    pub under: u64,
    pub over: u64,
    pub min: i64,
    pub max: i64,
    /// Ascending, non-zero.
    pub buckets: Vec<Bucket>,
    frac: Option<Box<HistFrac>>,
}

impl Default for Hist {
    fn default() -> Self {
        Self {
            under: 0,
            over: 0,
            min: i64::MAX,
            max: i64::MIN,
            buckets: Vec::new(),
            frac: None,
        }
    }
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzigzag(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

/// Reads a [`Hist::to_bytes`] blob (`v2`, legacy `v1`, or signed-slot `v3`) into `buckets`:
/// `([under, over], [min, max], buckets used)`, or `None` unless it is a well-formed, non-empty histogram.
fn parse(
    blob: &[u8],
    mut buckets: Option<&mut Vec<Bucket>>,
) -> Option<([u64; 2], [i64; 2], usize)> {
    let ver = *blob.first()?;
    if ver != VERSION && ver != VERSION_V1 && ver != VERSION_V3 {
        return None;
    }
    let mut at = 1;
    // Forwarding skips the normal decode/encode pass that canonicalizes varints.
    let forwarding = buckets.is_none();
    let read = |at: &mut usize| varint::get(blob, at, forwarding);
    let counts = [read(&mut at)?, read(&mut at)?];
    let range = [unzigzag(read(&mut at)?), unzigzag(read(&mut at)?)];
    let mut n = 0;
    let mut prev_mapped: Option<i16> = None;
    let mut prev_raw: Option<u64> = None;
    while at < blob.len() {
        let raw_s = if ver == VERSION_V1 {
            let b = *blob.get(at)?;
            at += 1;
            u64::from(b)
        } else {
            read(&mut at)?
        };
        let c = read(&mut at)?;
        if c == 0 {
            return None;
        }
        let mapped_s = if ver == VERSION_V1 {
            if raw_s as usize >= BUCKETS_V1 || prev_raw.is_some_and(|p| p >= raw_s) {
                return None;
            }
            prev_raw = Some(raw_s);
            let j = raw_s as usize;
            let mid = ((BOUNDS_V1[j] as f64) * (BOUNDS_V1[j + 1] as f64))
                .sqrt()
                .round() as i64;
            slot(mid)
        } else if ver == VERSION {
            if raw_s as usize >= BUCKETS || prev_raw.is_some_and(|p| p >= raw_s) {
                return None;
            }
            prev_raw = Some(raw_s);
            raw_s as i16
        } else {
            let signed = unzigzag(raw_s);
            let s = i16::try_from(signed).ok()?;
            if s >= UNDER || prev_mapped.is_some_and(|p| p >= s) {
                return None;
            }
            s
        };

        if let Some(buckets) = buckets.as_deref_mut() {
            if n > 0 && buckets[n - 1].slot() == mapped_s {
                buckets[n - 1].add_saturating(c);
            } else {
                buckets.push(Bucket::new(mapped_s, c));
                n += 1;
            }
        } else if c > MAX_BUCKET_COUNT {
            return None;
        } else {
            n += 1;
        }
        prev_mapped = Some(mapped_s);
    }
    Some((counts, range, n))
}

#[inline]
fn read_varint_with_canonical(blob: &[u8], at: &mut usize) -> Option<(u64, bool)> {
    if let Some(&b) = blob.get(*at).filter(|&&b| b < 0x80) {
        *at += 1;
        return Some((u64::from(b), true));
    }
    let start = *at;
    let v = varint::get(blob, at, false)?;
    let bytes = &blob[start..*at];
    let last = *bytes.last()?;
    let canonical = last != 0 && (bytes.len() < 10 || last <= 1);
    Some((v, canonical))
}

fn backfill_v3_buckets(slice: &[u8], count: usize) -> Option<Vec<Bucket>> {
    let mut decoded = Vec::with_capacity(count + 1);
    let mut at = 0;
    while at < slice.len() {
        let raw_s = varint::get(slice, &mut at, false)?;
        let c = varint::get(slice, &mut at, false)?;
        let s = i16::try_from(unzigzag(raw_s)).ok()?;
        decoded.push(Bucket::new(s, c));
    }
    Some(decoded)
}

type ParsedV4 = (f64, f64, i64, i64, Vec<(i16, u64)>, bool);

/// Reads a v4 blob (`[4, f64le under, f64le over, zigzag min, zigzag max, (zigzag slot, f64le count)...]`).
/// Returns `None` if malformed, non-finite, negative, `-0.0`, unsorted, zero-count, or `min > max`.
fn parse_v4(blob: &[u8]) -> Option<ParsedV4> {
    if blob.first() != Some(&VERSION_V4) || blob.len() < 19 {
        return None;
    }
    let under_bytes: [u8; 8] = blob[1..9].try_into().ok()?;
    let over_bytes: [u8; 8] = blob[9..17].try_into().ok()?;
    let under = is_canonical_nonneg_f64(under_bytes)?;
    let over = is_canonical_nonneg_f64(over_bytes)?;
    let mut at = 17;
    let (min_zz, c_min) = read_varint_with_canonical(blob, &mut at)?;
    let (max_zz, c_max) = read_varint_with_canonical(blob, &mut at)?;
    let min = unzigzag(min_zz);
    let max = unzigzag(max_zz);
    if min > max {
        return None;
    }
    let mut canonical = c_min && c_max;
    let mut buckets = Vec::new();
    let mut prev_slot: Option<i16> = None;
    while at < blob.len() {
        let (raw_s, cs) = read_varint_with_canonical(blob, &mut at)?;
        let c = read_f64_le(blob, &mut at)?;
        if c <= 0.0 {
            return None;
        }
        let s = i16::try_from(unzigzag(raw_s)).ok()?;
        if s >= UNDER || prev_slot.is_some_and(|p| p >= s) {
            return None;
        }
        canonical &= cs;
        buckets.push((s, norm_f64_bits(c)));
        prev_slot = Some(s);
    }
    Some((under, over, min, max, buckets, canonical))
}

fn hist_from_v4_parts(under: f64, over: f64, min: i64, max: i64, buckets: Vec<(i16, u64)>) -> Hist {
    hist_from_v4_parts_inner(under, over, min, max, buckets, true)
}

fn hist_from_v4_parts_inner(
    under: f64,
    over: f64,
    min: i64,
    max: i64,
    buckets: Vec<(i16, u64)>,
    shrink: bool,
) -> Hist {
    let all_int = under.fract() == 0.0
        && under <= u64::MAX as f64
        && over.fract() == 0.0
        && over <= u64::MAX as f64
        && buckets.iter().all(|&(_, bits)| {
            let c = f64::from_bits(bits);
            c.fract() == 0.0 && c <= MAX_BUCKET_COUNT as f64
        });
    if all_int {
        let mut int_buckets: Vec<Bucket> = buckets
            .into_iter()
            .map(|(s, bits)| Bucket::new(s, f64::from_bits(bits) as u64))
            .collect();
        if shrink {
            int_buckets.shrink_to_fit();
        }
        return Hist {
            under: under as u64,
            over: over as u64,
            min,
            max,
            buckets: int_buckets,
            frac: None,
        };
    }
    let mut frac_buckets = buckets;
    if shrink {
        frac_buckets.shrink_to_fit();
    }
    Hist {
        under: 0,
        over: 0,
        min,
        max,
        buckets: Vec::new(),
        frac: Some(Box::new(HistFrac {
            under: norm_f64_bits(under),
            over: norm_f64_bits(over),
            buckets: frac_buckets,
        })),
    }
}

impl Hist {
    /// Only current canonical, non-empty v3/v4 histograms can be forwarded without remapping or saturation.
    pub(super) fn can_forward(blob: &[u8]) -> bool {
        match blob.first() {
            Some(&VERSION_V3) => {
                parse(blob, None).is_some_and(|(counts, _, n)| n > 0 || counts != [0, 0])
            }
            Some(&VERSION_V4) => {
                parse_v4(blob).is_some_and(|(under, over, _, _, buckets, canon)| {
                    canon && (under > 0.0 || over > 0.0 || !buckets.is_empty())
                })
            }
            _ => false,
        }
    }

    /// Validates a histogram blob in one pass, returning canonical non-empty v3/v4 bytes for
    /// forwarding or a decoded [`Hist`] without calling `shrink_to_fit`.
    pub(super) fn decode_or_forward(blob: &[u8]) -> Option<DecodedHist<'_>> {
        let ver = *blob.first()?;
        if ver == VERSION_V4 {
            let (under, over, min, max, buckets, canonical) = parse_v4(blob)?;
            if canonical && (under > 0.0 || over > 0.0 || !buckets.is_empty()) {
                return Some(DecodedHist::Forward(blob));
            }
            return Some(DecodedHist::Decoded(hist_from_v4_parts(
                under, over, min, max, buckets,
            )));
        }
        if ver != VERSION_V3 {
            if ver != VERSION && ver != VERSION_V1 {
                return None;
            }
            let mut buckets = Vec::new();
            let ([under, over], [min, max], _) = parse(blob, Some(&mut buckets))?;
            return Some(DecodedHist::Decoded(Hist {
                under,
                over,
                min,
                max,
                buckets,
                frac: None,
            }));
        }
        let mut at = 1;
        let (under, c0) = read_varint_with_canonical(blob, &mut at)?;
        let (over, c1) = read_varint_with_canonical(blob, &mut at)?;
        let (min_zz, c2) = read_varint_with_canonical(blob, &mut at)?;
        let (max_zz, c3) = read_varint_with_canonical(blob, &mut at)?;
        let min = unzigzag(min_zz);
        let max = unzigzag(max_zz);
        let mut forward = c0 && c1 && c2 && c3;
        let body_start = at;
        let mut buckets = (!forward).then(Vec::new);
        let mut n = 0usize;
        let mut prev_slot: Option<i16> = None;
        while at < blob.len() {
            let entry_start = at;
            let (raw_s, cs) = if forward {
                read_varint_with_canonical(blob, &mut at)?
            } else {
                (varint::get(blob, &mut at, false)?, false)
            };
            let (c, cc) = if forward {
                read_varint_with_canonical(blob, &mut at)?
            } else {
                (varint::get(blob, &mut at, false)?, false)
            };
            if c == 0 {
                return None;
            }
            let s = i16::try_from(unzigzag(raw_s)).ok()?;
            if s >= UNDER || prev_slot.is_some_and(|p| p >= s) {
                return None;
            }
            if forward && (!cs || !cc || c > MAX_BUCKET_COUNT) {
                forward = false;
                let mut decoded = if n > 0 {
                    backfill_v3_buckets(&blob[body_start..entry_start], n)?
                } else {
                    Vec::new()
                };
                decoded.push(Bucket::new(s, c));
                buckets = Some(decoded);
            } else if let Some(decoded) = &mut buckets {
                decoded.push(Bucket::new(s, c));
            }
            n += 1;
            prev_slot = Some(s);
        }
        if forward && (n > 0 || under != 0 || over != 0) {
            return Some(DecodedHist::Forward(blob));
        }
        Some(DecodedHist::Decoded(Hist {
            under,
            over,
            min,
            max,
            buckets: buckets.unwrap_or_default(),
            frac: None,
        }))
    }

    fn promote_frac(&mut self) -> &mut HistFrac {
        if self.frac.is_none() {
            let f = HistFrac::from_raw(self.under, self.over, &self.buckets);
            self.under = 0;
            self.over = 0;
            self.buckets.clear();
            self.frac = Some(Box::new(f));
        }
        self.frac.as_deref_mut().expect("promoted")
    }

    pub fn add(&mut self, v: i64) {
        self.add_slot(v, slot(v));
    }

    /// Adds `v`, whose [`slot`] the caller already knows.
    #[inline]
    pub fn add_slot(&mut self, v: i64, s: i16) {
        if self.frac.is_some() {
            self.add_slot_weight(v, s, 1.0);
            return;
        }
        let v = v.clamp(-LIMIT, LIMIT);
        self.min = self.min.min(v);
        self.max = self.max.max(v);
        self.add_count(s, 1);
    }

    /// Adds `v` with exact Horvitz-Thompson weight `w` (ignores non-finite or non-positive weights).
    #[inline]
    pub fn add_weight(&mut self, v: i64, w: f64) {
        self.add_slot_weight(v, slot(v), w);
    }

    /// Adds `v` (whose [`slot`] is already known) with exact weight `w`.
    #[inline]
    pub fn add_slot_weight(&mut self, v: i64, s: i16, w: f64) {
        if !w.is_finite() || w <= 0.0 {
            return;
        }
        let clamped = v.clamp(-LIMIT, LIMIT);
        self.min = self.min.min(clamped);
        self.max = self.max.max(clamped);
        if self.frac.is_none() && w.fract() == 0.0 && w <= MAX_BUCKET_COUNT as f64 {
            let n = w as u64;
            let fits = match s {
                UNDER => self.under.checked_add(n).is_some(),
                OVER => self.over.checked_add(n).is_some(),
                _ => match self.buckets.binary_search_by_key(&s, |b| b.slot()) {
                    Ok(at) => self.buckets[at].count().saturating_add(n) <= MAX_BUCKET_COUNT,
                    Err(_) => true,
                },
            };
            if fits {
                self.add_count(s, n);
                return;
            }
        }
        self.promote_frac().add_count(s, w);
    }

    #[inline]
    fn add_count(&mut self, s: i16, n: u64) {
        match s {
            UNDER => self.under = self.under.saturating_add(n),
            OVER => self.over = self.over.saturating_add(n),
            _ => match self.buckets.binary_search_by_key(&s, |b| b.slot()) {
                Ok(at) => self.buckets[at].add_saturating(n),
                Err(at) => {
                    let next_len = self.buckets.len() + 1;
                    grow_buckets(&mut self.buckets, next_len);
                    self.buckets.insert(at, Bucket::new(s, n));
                }
            },
        }
    }

    pub fn count(&self) -> u64 {
        if let Some(f) = &self.frac {
            let n = f.count_f64();
            if n <= 0.0 {
                return 0;
            }
            return (n.round().min(u64::MAX as f64) as u64).max(1);
        }
        self.buckets
            .iter()
            .fold(self.under.saturating_add(self.over), |a, b| {
                a.saturating_add(b.count())
            })
    }

    pub fn count_f64(&self) -> f64 {
        if let Some(f) = &self.frac {
            return f.count_f64();
        }
        self.buckets
            .iter()
            .fold(self.under as f64 + self.over as f64, |a, b| {
                a + b.count() as f64
            })
    }

    pub fn is_empty(&self) -> bool {
        if let Some(f) = &self.frac {
            return f.is_empty();
        }
        self.under == 0 && self.over == 0 && self.buckets.is_empty()
    }

    pub fn merge(&mut self, other: &Hist) {
        if other.is_empty() {
            return;
        }
        match (&self.frac, &other.frac) {
            (None, None) => {
                if self.can_merge_raw_exact(other.under, other.over, &other.buckets) {
                    self.merge_parts(
                        [other.under, other.over],
                        [other.min, other.max],
                        &other.buckets,
                    );
                } else {
                    self.min = self.min.min(other.min);
                    self.max = self.max.max(other.max);
                    let rhs = HistFrac::from_raw(other.under, other.over, &other.buckets);
                    self.promote_frac()
                        .merge_parts(rhs.under_f(), rhs.over_f(), &rhs.buckets);
                }
            }
            (Some(_), Some(rhs)) => {
                self.min = self.min.min(other.min);
                self.max = self.max.max(other.max);
                self.frac.as_deref_mut().expect("some").merge_parts(
                    rhs.under_f(),
                    rhs.over_f(),
                    &rhs.buckets,
                );
            }
            (Some(_), None) => {
                self.min = self.min.min(other.min);
                self.max = self.max.max(other.max);
                let rhs = HistFrac::from_raw(other.under, other.over, &other.buckets);
                self.frac.as_deref_mut().expect("some").merge_parts(
                    rhs.under_f(),
                    rhs.over_f(),
                    &rhs.buckets,
                );
            }
            (None, Some(rhs)) => {
                self.min = self.min.min(other.min);
                self.max = self.max.max(other.max);
                self.promote_frac()
                    .merge_parts(rhs.under_f(), rhs.over_f(), &rhs.buckets);
            }
        }
    }

    fn can_merge_raw_exact(&self, under: u64, over: u64, theirs: &[Bucket]) -> bool {
        if self.under.checked_add(under).is_none() || self.over.checked_add(over).is_none() {
            return false;
        }
        let (mut i, mut j) = (0usize, 0usize);
        while i < self.buckets.len() && j < theirs.len() {
            match self.buckets[i].slot().cmp(&theirs[j].slot()) {
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
                std::cmp::Ordering::Equal => {
                    if self.buckets[i].count().saturating_add(theirs[j].count()) > MAX_BUCKET_COUNT
                    {
                        return false;
                    }
                    i += 1;
                    j += 1;
                }
            }
        }
        true
    }

    /// Merges a blob from [`Hist::to_bytes`] without decoding it into a [`Hist`]; false (and no
    /// change) if it is not one.
    pub fn merge_bytes(&mut self, blob: &[u8]) -> bool {
        let mut buckets = Vec::with_capacity(blob.len() / 2);
        self.merge_bytes_with(blob, &mut buckets)
    }

    /// Like [`Hist::merge_bytes`], reusing `scratch` to avoid allocating per call.
    pub fn merge_bytes_with(&mut self, blob: &[u8], scratch: &mut Vec<Bucket>) -> bool {
        if blob.first() == Some(&VERSION_V4) {
            let Some((under, over, min, max, buckets, _)) = parse_v4(blob) else {
                return false;
            };
            let decoded = hist_from_v4_parts(under, over, min, max, buckets);
            self.merge(&decoded);
            return true;
        }
        scratch.clear();
        let Some((counts, range, n)) = parse(blob, Some(scratch)) else {
            return false;
        };
        if self.frac.is_some() {
            if counts != [0, 0] || n > 0 {
                self.min = self.min.min(range[0]);
                self.max = self.max.max(range[1]);
                let rhs = HistFrac::from_raw(counts[0], counts[1], &scratch[..n]);
                self.frac.as_deref_mut().expect("some").merge_parts(
                    rhs.under_f(),
                    rhs.over_f(),
                    &rhs.buckets,
                );
            }
        } else {
            self.merge_parts(counts, range, &scratch[..n]);
        }
        true
    }

    fn merge_parts(&mut self, [under, over]: [u64; 2], [min, max]: [i64; 2], theirs: &[Bucket]) {
        self.min = self.min.min(min);
        self.max = self.max.max(max);
        self.under = self.under.saturating_add(under);
        self.over = self.over.saturating_add(over);
        // Both sides ascend: count the new slots, grow once (capped at BUCKETS), then merge in place.
        let mine = &self.buckets;
        let (mut a, mut fresh) = (0, 0);
        for b in theirs {
            let s = b.slot();
            while a < mine.len() && mine[a].slot() < s {
                a += 1;
            }
            if a == mine.len() || mine[a].slot() != s {
                fresh += 1;
            }
        }
        let (mut a, mut b) = (self.buckets.len(), theirs.len());
        let target = a + fresh;
        grow_buckets(&mut self.buckets, target);
        self.buckets.resize(target, Bucket::ZERO);
        let mut at = self.buckets.len();
        while b > 0 {
            at -= 1;
            let mut y = theirs[b - 1];
            match a.checked_sub(1).map(|i| self.buckets[i]) {
                Some(x) if x.slot() > y.slot() => {
                    self.buckets[at] = x;
                    a -= 1;
                }
                Some(x) if x.slot() == y.slot() => {
                    y.add_saturating(x.count());
                    self.buckets[at] = y;
                    a -= 1;
                    b -= 1;
                }
                _ => {
                    self.buckets[at] = y;
                    b -= 1;
                }
            }
        }
    }

    /// Appends the v3 (integer) or v4 (fractional) wire encoding to `out` when non-empty.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> bool {
        if let Some(f) = &self.frac {
            return f.encode_into(self.min, self.max, out);
        }
        if self.is_empty() {
            return false;
        }
        out.reserve(12 + self.buckets.len() * 4);
        out.push(VERSION_V3);
        varint::put(out, self.under);
        varint::put(out, self.over);
        varint::put(out, zigzag(self.min));
        varint::put(out, zigzag(self.max));
        for b in &self.buckets {
            varint::put(out, zigzag(i64::from(b.slot())));
            varint::put(out, b.count());
        }
        true
    }

    /// `None` when empty: an empty histogram is written as null.
    pub fn to_bytes(&self) -> Option<Vec<u8>> {
        if self.is_empty() {
            return None;
        }
        let mut out = Vec::with_capacity(12 + self.buckets.len() * 4);
        self.encode_into(&mut out).then_some(out)
    }

    pub fn from_bytes(blob: &[u8]) -> Option<Self> {
        Self::from_bytes_inner(blob, true)
    }

    pub(super) fn from_bytes_for_merge(blob: &[u8]) -> Option<Self> {
        Self::from_bytes_inner(blob, false)
    }

    fn from_bytes_inner(blob: &[u8], shrink: bool) -> Option<Self> {
        if blob.first() == Some(&VERSION_V4) {
            let (under, over, min, max, buckets, _) = parse_v4(blob)?;
            return Some(hist_from_v4_parts_inner(
                under, over, min, max, buckets, shrink,
            ));
        }
        let mut buckets = Vec::new();
        let ([under, over], [min, max], _) = parse(blob, Some(&mut buckets))?;
        if shrink {
            buckets.shrink_to_fit();
        }
        Some(Hist {
            under,
            over,
            min,
            max,
            buckets,
            frac: None,
        })
    }

    /// Reads exact `max` from a canonical V3 or V4 blob without decoding buckets.
    pub(super) fn packed_max(blob: &[u8]) -> Option<i64> {
        let mut at = match blob.first() {
            Some(&VERSION_V3) => {
                let mut at = 1;
                let _under = varint::get(blob, &mut at, true)?;
                let _over = varint::get(blob, &mut at, true)?;
                at
            }
            Some(&VERSION_V4) if blob.len() >= 19 => 17,
            _ => return None,
        };
        let _min = unzigzag(varint::get(blob, &mut at, true)?);
        let max = unzigzag(varint::get(blob, &mut at, true)?);
        Some(max)
    }

    /// The `q` quantile (nearest rank), returning exact `min`/`max` for boundary ranks
    /// (`rank == 1` or `rank == n`), and reading interior ranks at the bucket's geometric
    /// middle clamped to `[min, max]`.
    pub fn quantile(&self, q: f64) -> Option<f64> {
        if let Some(f) = &self.frac {
            let n = f.count_f64();
            if n <= 0.0 {
                return None;
            }
            let qc = q.clamp(0.0, 1.0);
            if qc <= 0.0 {
                return Some(self.min as f64);
            }
            if qc >= 1.0 {
                return Some(self.max as f64);
            }
            let target = qc * n;
            let mut seen = f.under_f();
            if target <= seen {
                return Some(self.min as f64);
            }
            for &(s, bits) in &f.buckets {
                seen += f64::from_bits(bits);
                if target <= seen {
                    let mid = bucket_midpoint(s);
                    return Some(mid.max(self.min as f64).min(self.max as f64));
                }
            }
            return Some(self.max as f64);
        }
        let n = self.count();
        if n == 0 {
            return None;
        }
        let rank = ((q.clamp(0.0, 1.0) * n as f64).ceil() as u64).clamp(1, n);
        if rank == 1 {
            return Some(self.min as f64);
        }
        if rank == n {
            return Some(self.max as f64);
        }
        let mut seen = self.under;
        if rank <= seen {
            return Some(self.min as f64);
        }
        for b in &self.buckets {
            seen += b.count();
            if rank <= seen {
                let mid = bucket_midpoint(b.slot());
                return Some(mid.max(self.min as f64).min(self.max as f64));
            }
        }
        Some(self.max as f64)
    }
}

const _: () = assert!(BUCKETS <= u16::MAX as usize);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DenseHist {
    pub(crate) under: u64,
    pub(crate) over: u64,
    pub(crate) min: i64,
    pub(crate) max: i64,
    non_zero: u16,
    pub(crate) counts: Option<Box<[u32; BUCKETS]>>,
    pub(crate) extra: Vec<Bucket>,
}

impl Drop for DenseHist {
    fn drop(&mut self) {
        if let Some(mut c) = self.counts.take() {
            if self.non_zero > 0 {
                c.fill(0);
            }
            COUNTS_POOL.with(|pool| {
                let mut p = pool.borrow_mut();
                if p.len() < 128 {
                    p.push(c);
                }
            });
        }
    }
}

impl DenseHist {
    fn from_raw(h: RawHist) -> Box<Self> {
        let mut counts = COUNTS_POOL
            .with(|pool| pool.borrow_mut().pop())
            .unwrap_or_else(|| {
                vec![0u32; BUCKETS]
                    .into_boxed_slice()
                    .try_into()
                    .expect("vec length equals BUCKETS")
            });
        let mut extra = Vec::new();
        let mut non_zero = 0u16;
        for b in h.buckets {
            let s = b.slot();
            let count = b.count();
            if (0..BUCKETS as i16).contains(&s) {
                let c = &mut counts[s as usize];
                let was_zero = *c == 0;
                let total = u64::from(*c).saturating_add(count);
                if total != 0 && was_zero {
                    non_zero += 1;
                }
                if total <= u64::from(u32::MAX) {
                    *c = total as u32;
                } else {
                    *c = u32::MAX;
                    Self::add_extra(&mut extra, s, total - u64::from(u32::MAX));
                }
            } else {
                Self::add_extra(&mut extra, s, count);
            }
        }
        Box::new(Self {
            under: h.under,
            over: h.over,
            min: h.min,
            max: h.max,
            non_zero,
            counts: Some(counts),
            extra,
        })
    }

    #[cfg(test)]
    fn from_hist(h: Hist) -> Box<Self> {
        Self::from_raw(RawHist {
            under: h.under,
            over: h.over,
            min: h.min,
            max: h.max,
            buckets: h.buckets,
        })
    }

    fn add_extra(extra: &mut Vec<Bucket>, s: i16, n: u64) {
        match extra.binary_search_by_key(&s, |b| b.slot()) {
            Ok(at) => extra[at].add_saturating(n),
            Err(at) => {
                let next_len = extra.len() + 1;
                grow_buckets(extra, next_len);
                extra.insert(at, Bucket::new(s, n));
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn add_overflow(extra: &mut Vec<Bucket>, s: i16, n: u64) {
        Self::add_extra(extra, s, n);
    }

    #[inline]
    pub(crate) fn add_slot(&mut self, v: i64, s: i16) {
        let v = v.clamp(-LIMIT, LIMIT);
        self.min = self.min.min(v);
        self.max = self.max.max(v);
        match s {
            UNDER => self.under = self.under.saturating_add(1),
            OVER => self.over = self.over.saturating_add(1),
            s if (0..BUCKETS as i16).contains(&s) => {
                let c = &mut self.counts.as_mut().unwrap()[s as usize];
                if *c == 0 {
                    self.non_zero += 1;
                    *c = 1;
                } else if let Some(next) = c.checked_add(1) {
                    *c = next;
                } else {
                    Self::add_overflow(&mut self.extra, s, 1);
                }
            }
            _ => Self::add_extra(&mut self.extra, s, 1),
        }
    }

    fn add_bucket_count(&mut self, s: i16, n: u64) {
        if n == 0 {
            return;
        }
        if (0..BUCKETS as i16).contains(&s) {
            let c = &mut self.counts.as_mut().unwrap()[s as usize];
            if *c == 0 {
                self.non_zero += 1;
            }
            let sum = u64::from(*c).saturating_add(n);
            if let Ok(next) = u32::try_from(sum) {
                *c = next;
            } else {
                *c = u32::MAX;
                Self::add_overflow(&mut self.extra, s, sum - u64::from(u32::MAX));
            }
        } else {
            Self::add_extra(&mut self.extra, s, n);
        }
    }

    fn merge_raw(&mut self, other: &RawHist) {
        if other.is_empty() {
            return;
        }
        self.under = self.under.saturating_add(other.under);
        self.over = self.over.saturating_add(other.over);
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        for b in &other.buckets {
            self.add_bucket_count(b.slot(), b.count());
        }
    }

    #[cfg(test)]
    fn merge_hist(&mut self, other: &Hist) {
        if other.is_empty() {
            return;
        }
        self.under = self.under.saturating_add(other.under);
        self.over = self.over.saturating_add(other.over);
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        for b in &other.buckets {
            self.add_bucket_count(b.slot(), b.count());
        }
    }

    fn merge_dense(&mut self, other: &DenseHist) {
        if other.is_empty() {
            return;
        }
        self.under = self.under.saturating_add(other.under);
        self.over = self.over.saturating_add(other.over);
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        for (i, &c) in other.counts.as_ref().unwrap().iter().enumerate() {
            if c != 0 {
                self.add_bucket_count(i as i16, u64::from(c));
            }
        }
        for b in &other.extra {
            self.add_bucket_count(b.slot(), b.count());
        }
    }

    fn is_empty(&self) -> bool {
        self.non_zero == 0 && self.under == 0 && self.over == 0 && self.extra.is_empty()
    }

    /// Visits all non-zero buckets in ascending slot order, summing `counts[i]` with any
    /// overflow entries stored in `extra` and clamping each bucket to `MAX_BUCKET_COUNT`.
    #[inline]
    fn for_each_bucket(&self, mut f: impl FnMut(i16, u64)) {
        let mut ei = 0;
        while ei < self.extra.len() && self.extra[ei].slot() < 0 {
            let b = self.extra[ei];
            f(b.slot(), b.count());
            ei += 1;
        }
        for (i, &c) in self.counts.as_ref().unwrap().iter().enumerate() {
            let slot = i as i16;
            let mut extra_count = 0u64;
            while ei < self.extra.len() && self.extra[ei].slot() == slot {
                extra_count = extra_count.saturating_add(self.extra[ei].count());
                ei += 1;
            }
            let total = u64::from(c)
                .saturating_add(extra_count)
                .min(MAX_BUCKET_COUNT);
            if total != 0 {
                f(slot, total);
            }
        }
        while ei < self.extra.len() {
            let b = self.extra[ei];
            f(b.slot(), b.count());
            ei += 1;
        }
    }

    #[inline]
    fn for_each_bucket_rev(&self, mut f: impl FnMut(i16, u64)) {
        let mut ei = self.extra.len();
        while ei > 0 && self.extra[ei - 1].slot() >= BUCKETS as i16 {
            ei -= 1;
            let b = self.extra[ei];
            f(b.slot(), b.count());
        }
        for (i, &c) in self.counts.as_ref().unwrap().iter().enumerate().rev() {
            let slot = i as i16;
            let mut extra_count = 0u64;
            while ei > 0 && self.extra[ei - 1].slot() == slot {
                ei -= 1;
                extra_count = extra_count.saturating_add(self.extra[ei].count());
            }
            let total = u64::from(c)
                .saturating_add(extra_count)
                .min(MAX_BUCKET_COUNT);
            if total != 0 {
                f(slot, total);
            }
        }
        while ei > 0 {
            ei -= 1;
            let b = self.extra[ei];
            f(b.slot(), b.count());
        }
    }

    pub(crate) fn count(&self) -> u64 {
        let mut total = self.under.saturating_add(self.over);
        self.for_each_bucket(|_, c| total = total.saturating_add(c));
        total
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) -> bool {
        if self.is_empty() {
            return false;
        }
        out.reserve(12 + (self.extra.len() + usize::from(self.non_zero)) * 4);
        out.push(VERSION_V3);
        varint::put(out, self.under);
        varint::put(out, self.over);
        varint::put(out, zigzag(self.min));
        varint::put(out, zigzag(self.max));
        self.for_each_bucket(|slot, total| {
            varint::put(out, zigzag(i64::from(slot)));
            varint::put(out, total);
        });
        true
    }

    pub(crate) fn into_hist(self) -> Hist {
        let mut buckets = Vec::with_capacity(self.extra.len() + usize::from(self.non_zero));
        self.for_each_bucket(|slot, total| buckets.push(Bucket::new(slot, total)));
        Hist {
            under: self.under,
            over: self.over,
            min: self.min,
            max: self.max,
            buckets,
            frac: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AccumHist {
    Sparse { hist: RawHist, obs: u32 },
    SparseCapped(RawHist),
    Dense(Box<DenseHist>),
    Weighted(Box<Hist>),
}

impl Default for AccumHist {
    fn default() -> Self {
        Self::Sparse {
            hist: RawHist::default(),
            obs: 0,
        }
    }
}

impl AccumHist {
    #[inline]
    pub(crate) fn add_slot_budget(&mut self, v: i64, s: i16, dense_left: &mut usize) {
        match self {
            Self::Sparse { hist, obs } => {
                let next_obs = obs.saturating_add(1);
                *obs = next_obs;
                if next_obs >= DENSE_PROMOTE_MIN_COUNT && hist.buckets.len() >= DENSE_PROMOTE_AT {
                    if *dense_left == 0 {
                        let mut h = std::mem::take(hist);
                        h.add_slot(v, s);
                        *self = Self::SparseCapped(h);
                        return;
                    }
                    if (0..BUCKETS as i16).contains(&s) {
                        let mut dense = DenseHist::from_raw(std::mem::take(hist));
                        *dense_left -= 1;
                        dense.add_slot(v, s);
                        *self = Self::Dense(dense);
                        return;
                    }
                }
                hist.add_slot(v, s);
            }
            Self::SparseCapped(h) => h.add_slot(v, s),
            Self::Dense(d) => d.add_slot(v, s),
            Self::Weighted(h) => h.add_slot_weight(v, s, 1.0),
        }
    }

    #[inline]
    pub(crate) fn add_slot_weight_budget(
        &mut self,
        v: i64,
        s: i16,
        w: f64,
        dense_left: &mut usize,
    ) {
        if w == 1.0 {
            self.add_slot_budget(v, s, dense_left);
            return;
        }
        if !w.is_finite() || w <= 0.0 {
            return;
        }
        if !matches!(self, Self::Weighted(_)) && w.fract() == 0.0 && w <= MAX_BUCKET_COUNT as f64 {
            let n = w as u64;
            match self {
                Self::Sparse { hist, .. } | Self::SparseCapped(hist)
                    if hist.can_add_count_exact(s, n) =>
                {
                    let clamped = v.clamp(-LIMIT, LIMIT);
                    hist.min = hist.min.min(clamped);
                    hist.max = hist.max.max(clamped);
                    hist.add_count(s, n);
                    return;
                }
                Self::Dense(d) if n <= u64::from(u32::MAX) => {
                    let clamped = v.clamp(-LIMIT, LIMIT);
                    d.min = d.min.min(clamped);
                    d.max = d.max.max(clamped);
                    match s {
                        UNDER => {
                            if let Some(next) = d.under.checked_add(n) {
                                d.under = next;
                                return;
                            }
                        }
                        OVER => {
                            if let Some(next) = d.over.checked_add(n) {
                                d.over = next;
                                return;
                            }
                        }
                        _ => {
                            let existing = if (0..BUCKETS as i16).contains(&s) {
                                u64::from(d.counts.as_ref().unwrap()[s as usize])
                            } else {
                                0
                            } + d
                                .extra
                                .iter()
                                .find(|b| b.slot() == s)
                                .map_or(0, |b| b.count());
                            if existing.saturating_add(n) <= MAX_BUCKET_COUNT {
                                d.add_bucket_count(s, n);
                                return;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        let mut h = match std::mem::take(self) {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.into_hist(),
            Self::Dense(d) => d.into_hist(),
            Self::Weighted(h) => *h,
        };
        h.add_slot_weight(v, s, w);
        *self = Self::Weighted(Box::new(h));
    }

    #[inline]
    pub(crate) fn merge(&mut self, other: &AccumHist) {
        if other.is_empty() {
            return;
        }
        let mut promoted: Option<Hist> = None;
        match (&mut *self, other) {
            (Self::Dense(d), Self::Dense(o)) => {
                let mut h = d.clone().into_hist();
                let o_h = o.clone().into_hist();
                if h.can_merge_raw_exact(o_h.under, o_h.over, &o_h.buckets) {
                    d.merge_dense(o);
                } else {
                    h.merge(&o_h);
                    promoted = Some(h);
                }
            }
            (Self::Dense(d), Self::Sparse { hist, .. } | Self::SparseCapped(hist)) => {
                let mut h = d.clone().into_hist();
                if h.can_merge_raw_exact(hist.under, hist.over, &hist.buckets) {
                    d.merge_raw(hist);
                } else {
                    h.merge(&hist.clone().into_hist());
                    promoted = Some(h);
                }
            }
            (
                Self::Sparse { hist, .. } | Self::SparseCapped(hist),
                Self::Sparse { hist: o, .. } | Self::SparseCapped(o),
            ) => {
                let mut h = hist.clone().into_hist();
                if h.can_merge_raw_exact(o.under, o.over, &o.buckets) {
                    hist.merge_parts([o.under, o.over], [o.min, o.max], &o.buckets);
                } else {
                    h.merge(&o.clone().into_hist());
                    promoted = Some(h);
                }
            }
            (Self::Sparse { hist, .. } | Self::SparseCapped(hist), Self::Dense(o)) => {
                let mut h = hist.clone().into_hist();
                let o_h = o.clone().into_hist();
                if h.can_merge_raw_exact(o_h.under, o_h.over, &o_h.buckets) {
                    hist.merge_dense(o);
                } else {
                    h.merge(&o_h);
                    promoted = Some(h);
                }
            }
            (Self::Weighted(h), Self::Weighted(o)) => h.merge(o),
            (Self::Weighted(h), Self::Sparse { hist, .. } | Self::SparseCapped(hist)) => {
                h.merge(&hist.clone().into_hist());
            }
            (Self::Weighted(h), Self::Dense(o)) => {
                h.merge(&o.clone().into_hist());
            }
            (this, Self::Weighted(o)) => {
                let mut h = match std::mem::take(this) {
                    Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.into_hist(),
                    Self::Dense(d) => d.into_hist(),
                    Self::Weighted(h) => *h,
                };
                h.merge(o);
                *this = Self::Weighted(Box::new(h));
            }
        }
        if let Some(h) = promoted {
            *self = Self::Weighted(Box::new(h));
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.is_empty(),
            Self::Dense(d) => d.is_empty(),
            Self::Weighted(h) => h.is_empty(),
        }
    }

    #[inline]
    pub(crate) fn max(&self) -> i64 {
        match self {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.max,
            Self::Dense(d) => d.max,
            Self::Weighted(h) => h.max,
        }
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn count(&self) -> u64 {
        match self {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.count(),
            Self::Dense(d) => d.count(),
            Self::Weighted(h) => h.count(),
        }
    }

    #[inline]
    pub(crate) fn count_f64(&self) -> f64 {
        match self {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.count() as f64,
            Self::Dense(d) => d.count() as f64,
            Self::Weighted(h) => h.count_f64(),
        }
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) -> bool {
        match self {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.encode_into(out),
            Self::Dense(d) => d.encode_into(out),
            Self::Weighted(h) => h.encode_into(out),
        }
    }

    pub(crate) fn to_bytes(&self) -> Option<Vec<u8>> {
        match self {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => {
                let mut out = Vec::new();
                hist.encode_into(&mut out).then_some(out)
            }
            Self::Dense(d) => {
                let mut out = Vec::new();
                d.encode_into(&mut out).then_some(out)
            }
            Self::Weighted(h) => h.to_bytes(),
        }
    }

    #[cfg(test)]
    pub(crate) fn into_hist(self) -> Hist {
        match self {
            Self::Sparse { hist, .. } | Self::SparseCapped(hist) => hist.into_hist(),
            Self::Dense(d) => d.into_hist(),
            Self::Weighted(h) => *h,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwarding_preserves_canonical_counts_only() {
        let canonical = [VERSION_V3, 0, 0, 200, 1, 200, 1, 0, 1];
        assert!(Hist::can_forward(&canonical));
        for count in [
            &[0x81, 0][..],
            &[0x81, 128, 128, 128, 128, 128, 128, 128, 128, 2],
        ] {
            let mut blob = canonical[..8].to_vec();
            blob.extend_from_slice(count);
            assert_eq!(
                Hist::from_bytes(&blob).unwrap().to_bytes().unwrap(),
                canonical
            );
            assert!(!Hist::can_forward(&blob));
        }
    }

    #[test]
    fn encode_into_matches_to_bytes_and_from_bytes_shrinks_buckets() {
        let empty = Hist::default();
        let mut scratch = vec![1, 2, 3];
        scratch.clear();
        assert!(!empty.encode_into(&mut scratch));
        assert!(scratch.is_empty());

        let mut h = Hist::default();
        for v in [1, 10, 100, 1_000, 10_000, 100_000, 1_000_000] {
            h.add(v);
        }
        let expected = h.to_bytes().unwrap();
        assert!(h.encode_into(&mut scratch));
        assert_eq!(scratch, expected);

        let decoded = Hist::from_bytes(&scratch).unwrap();
        assert_eq!(decoded, h);
        assert_eq!(decoded.buckets.capacity(), decoded.buckets.len());

        let for_merge = Hist::from_bytes_for_merge(&scratch).unwrap();
        assert_eq!(for_merge, h);

        let mut weighted = Hist::default();
        weighted.add_weight(500, 1.5);
        weighted.add_weight(25_000, 2.25);
        let v4 = weighted.to_bytes().unwrap();
        let v4_shrunk = Hist::from_bytes(&v4).unwrap();
        let v4_merge = Hist::from_bytes_for_merge(&v4).unwrap();
        assert_eq!(v4_merge, v4_shrunk);
        assert_eq!(v4_merge, weighted);
    }

    #[test]
    fn packed_max_reads_v3_max_without_decoding() {
        let mut h = Hist::default();
        for v in [-10, 0, 123, 7_500_000] {
            h.add(v);
        }
        let encoded = h.to_bytes().unwrap();
        assert_eq!(Hist::packed_max(&encoded), Some(7_500_000));
        assert_eq!(Hist::packed_max(&[]), None);
        assert_eq!(Hist::packed_max(&[VERSION, 0, 0, 0, 0]), None);
    }

    #[test]
    fn decode_or_forward_forwards_canonical_non_empty_v3() {
        let with_bucket = [VERSION_V3, 0, 0, 200, 1, 200, 1, 0, 1];
        assert!(matches!(
            Hist::decode_or_forward(&with_bucket),
            Some(DecodedHist::Forward(b)) if b == with_bucket
        ));
        let under_only = [VERSION_V3, 1, 0, 0, 0];
        assert!(matches!(
            Hist::decode_or_forward(&under_only),
            Some(DecodedHist::Forward(b)) if b == under_only
        ));
        let over_only = [VERSION_V3, 0, 1, 0, 0];
        assert!(matches!(
            Hist::decode_or_forward(&over_only),
            Some(DecodedHist::Forward(b)) if b == over_only
        ));
    }

    #[test]
    fn decode_or_forward_decodes_empty_v3_and_legacy_v1_v2() {
        let empty_v3 = [VERSION_V3, 0, 0, 0, 0];
        assert!(matches!(
            Hist::decode_or_forward(&empty_v3),
            Some(DecodedHist::Decoded(h)) if h.is_empty()
        ));

        let v2 = [VERSION, 1, 2, 200, 1, 200, 1, 5, 3];
        let expected_v2 = Hist::from_bytes(&v2).unwrap();
        assert!(matches!(
            Hist::decode_or_forward(&v2),
            Some(DecodedHist::Decoded(h)) if h == expected_v2
        ));

        let v1 = [VERSION_V1, 0, 0, 200, 1, 200, 1, 0, 2, 1, 4];
        let expected_v1 = Hist::from_bytes(&v1).unwrap();
        assert!(matches!(
            Hist::decode_or_forward(&v1),
            Some(DecodedHist::Decoded(h)) if h == expected_v1
        ));
    }

    #[test]
    fn decode_or_forward_decodes_noncanonical_and_saturating_v3() {
        let mut header_noncanon = vec![VERSION_V3, 0x80, 0x00, 0, 200, 1, 200, 1, 0, 1, 2, 3];
        let expected_header = Hist::from_bytes(&header_noncanon).unwrap();
        assert!(matches!(
            Hist::decode_or_forward(&header_noncanon),
            Some(DecodedHist::Decoded(h)) if h == expected_header
        ));

        let mut mid_noncanon_count = vec![VERSION_V3, 0, 0, 200, 1, 200, 1];
        mid_noncanon_count.extend_from_slice(&[0, 5, 2, 0x81, 0x00, 4, 7]);
        let expected_count = Hist::from_bytes(&mid_noncanon_count).unwrap();
        assert!(matches!(
            Hist::decode_or_forward(&mid_noncanon_count),
            Some(DecodedHist::Decoded(h)) if h == expected_count
        ));

        let mut mid_noncanon_slot = vec![VERSION_V3, 0, 0, 200, 1, 200, 1];
        mid_noncanon_slot.extend_from_slice(&[0, 5, 0x82, 0x00, 3, 4, 7]);
        let expected_slot = Hist::from_bytes(&mid_noncanon_slot).unwrap();
        assert!(matches!(
            Hist::decode_or_forward(&mid_noncanon_slot),
            Some(DecodedHist::Decoded(h)) if h == expected_slot
        ));

        let mut noncanon_10byte = vec![VERSION_V3, 0, 0, 200, 1, 200, 1, 0];
        noncanon_10byte.extend_from_slice(&[0xff; 9]);
        noncanon_10byte.push(0x7f);
        let expected_10byte = Hist::from_bytes(&noncanon_10byte).unwrap();
        assert_eq!(expected_10byte.buckets[0].count(), MAX_BUCKET_COUNT);
        assert!(matches!(
            Hist::decode_or_forward(&noncanon_10byte),
            Some(DecodedHist::Decoded(h)) if h == expected_10byte
        ));

        let mut over_max = vec![VERSION_V3, 0, 0, 200, 1, 200, 1, 0, 2, 2];
        varint::put(&mut over_max, MAX_BUCKET_COUNT + 1);
        over_max.extend_from_slice(&[4, 9]);
        let expected_over = Hist::from_bytes(&over_max).unwrap();
        assert_eq!(expected_over.buckets[1].count(), MAX_BUCKET_COUNT);
        assert!(matches!(
            Hist::decode_or_forward(&over_max),
            Some(DecodedHist::Decoded(h)) if h == expected_over
        ));

        let mut first_over_max = vec![VERSION_V3, 0, 0, 200, 1, 200, 1, 0];
        varint::put(&mut first_over_max, MAX_BUCKET_COUNT + 5);
        let expected_first = Hist::from_bytes(&first_over_max).unwrap();
        assert_eq!(expected_first.buckets[0].count(), MAX_BUCKET_COUNT);
        assert!(matches!(
            Hist::decode_or_forward(&first_over_max),
            Some(DecodedHist::Decoded(h)) if h == expected_first
        ));

        header_noncanon.extend_from_slice(&[2, 0]);
        assert!(Hist::decode_or_forward(&header_noncanon).is_none());
    }

    #[test]
    fn decode_or_forward_rejects_corrupt_and_truncated_blobs() {
        let mut under_slot = vec![VERSION_V3, 0, 0, 0, 0];
        varint::put(&mut under_slot, zigzag(i64::from(UNDER)));
        under_slot.push(1);

        let mut over_slot = vec![VERSION_V3, 0, 0, 0, 0];
        varint::put(&mut over_slot, zigzag(i64::from(OVER)));
        over_slot.push(1);

        let mut slot_overflow = vec![VERSION_V3, 0, 0, 0, 0];
        varint::put(&mut slot_overflow, zigzag(i64::from(i16::MAX) + 1));
        slot_overflow.push(1);

        let mut eleven_byte = vec![VERSION_V3, 0, 0, 0, 0, 0];
        eleven_byte.extend(std::iter::repeat_n(0x80, 10));
        eleven_byte.push(0x00);

        let mut bad_after_fallback = vec![VERSION_V3, 0, 0, 0, 0];
        bad_after_fallback.extend_from_slice(&[0, 1, 2, 0x81, 0x00, 2, 1]);

        let mut bad_v2 = vec![VERSION, 0, 0, 0, 0];
        varint::put(&mut bad_v2, BUCKETS as u64);
        bad_v2.push(1);

        let mut bad_v1 = vec![VERSION_V1, 0, 0, 0, 0, BUCKETS_V1 as u8, 1];
        let cases: [&[u8]; 15] = [
            &[],
            &[0],
            &[4, 0, 0, 0, 0],
            &[VERSION_V3, 0, 0, 0],
            &[VERSION_V3, 0, 0, 200, 1, 200, 1, 0],
            &[VERSION_V3, 0, 0, 0, 0, 0, 0],
            &[VERSION_V3, 0, 0, 0, 0, 4, 1, 2, 1],
            &[VERSION_V3, 0, 0, 0, 0, 4, 1, 4, 1],
            &[VERSION_V3, 0x80, 0x00, 0, 0, 0, 4, 1, 2, 1],
            &under_slot,
            &over_slot,
            &slot_overflow,
            &eleven_byte,
            &bad_after_fallback,
            &bad_v2,
        ];
        for blob in cases {
            assert!(Hist::decode_or_forward(blob).is_none(), "{blob:?}");
            assert!(Hist::from_bytes(blob).is_none(), "{blob:?}");
        }
        assert!(Hist::decode_or_forward(&bad_v1).is_none());
        assert!(Hist::from_bytes(&bad_v1).is_none());
        bad_v1[5] = 0;
        bad_v1[6] = 0;
        assert!(Hist::decode_or_forward(&bad_v1).is_none());
        assert!(Hist::from_bytes(&bad_v1).is_none());
    }

    #[test]
    fn slot_lut_matches_partition_point_and_edge_cases() {
        let ref_in_range = |v: i64| {
            BOUNDS
                .partition_point(|&b| b <= v)
                .saturating_sub(1)
                .min(BUCKETS - 1) as i16
        };
        for v in 100..10_000 {
            assert_eq!(slot(v), ref_in_range(v), "v={v}");
        }
        for v in 59_990_000..60_000_000 {
            assert_eq!(slot(v), ref_in_range(v), "v={v}");
        }
        for &b in &BOUNDS {
            for v in [b - 1, b, b + 1] {
                if (100..60_000_000).contains(&v) {
                    assert_eq!(slot(v), ref_in_range(v), "v={v}");
                }
            }
        }
        for v in [i64::MIN, -100, -1, 0] {
            assert_eq!(slot(v), UNDER, "v={v}");
        }
        for v in [1, 2, 10, 50, 98, 99] {
            let expected = ((((v as f64) / 100.0).ln() / 600_000_f64.ln()) * BUCKETS as f64)
                .floor()
                .clamp(i64::from(i16::MIN) as f64, -1.0) as i16;
            assert_eq!(slot(v), expected, "v={v}");
        }
        for v in [60_000_000, 60_000_001, 100_000_000, 1_000_000_000, i64::MAX] {
            let expected = ((((v as f64) / 100.0).ln() / 600_000_f64.ln()) * BUCKETS as f64)
                .floor()
                .clamp(BUCKETS as f64, f64::from(UNDER - 1)) as i16;
            assert_eq!(slot(v), expected, "v={v}");
        }
    }

    #[test]
    fn accum_hist_promotes_with_budget_and_matches_hist_bytes() {
        assert_eq!(std::mem::size_of::<[u32; BUCKETS]>(), 2688);
        assert_eq!(std::mem::size_of::<AccumHist>(), 64);

        fn push_pair(acc: &mut AccumHist, plain: &mut Hist, v: i64, s: i16, left: &mut usize) {
            acc.add_slot_budget(v, s, left);
            plain.add_slot(v, s);
        }

        let mut capped = AccumHist::default();
        let mut plain_capped = Hist::default();
        let mut zero_left = 0usize;
        for i in 0..24i64 {
            let v = BOUNDS[i as usize * 10];
            push_pair(&mut capped, &mut plain_capped, v, slot(v), &mut zero_left);
        }
        assert!(matches!(capped, AccumHist::Sparse { .. }));
        for _ in 24..DENSE_PROMOTE_MIN_COUNT as i64 {
            let v = BOUNDS[0];
            push_pair(&mut capped, &mut plain_capped, v, slot(v), &mut zero_left);
        }
        assert!(matches!(capped, AccumHist::SparseCapped(_)));
        assert_eq!(zero_left, 0);
        assert_eq!(capped.to_bytes(), plain_capped.to_bytes());
        assert_eq!(capped.count(), plain_capped.count());
        assert_eq!(capped.into_hist(), plain_capped);

        let mut acc = AccumHist::default();
        let mut plain = Hist::default();
        let mut dense_left = 1usize;
        push_pair(&mut acc, &mut plain, 25, -10, &mut dense_left);
        push_pair(
            &mut acc,
            &mut plain,
            80_000_000,
            BUCKETS as i16 + 5,
            &mut dense_left,
        );
        for i in 0..14usize {
            let v = BOUNDS[i * 20];
            push_pair(&mut acc, &mut plain, v, slot(v), &mut dense_left);
        }
        assert!(
            matches!(acc, AccumHist::Sparse { ref hist, obs: 16 } if hist.buckets.len() == DENSE_PROMOTE_AT)
        );
        assert_eq!(dense_left, 1);

        push_pair(&mut acc, &mut plain, 0, UNDER, &mut dense_left);
        push_pair(&mut acc, &mut plain, -(LIMIT + 50), UNDER, &mut dense_left);
        push_pair(&mut acc, &mut plain, LIMIT + 50, OVER, &mut dense_left);
        push_pair(&mut acc, &mut plain, 12, -50, &mut dense_left);
        push_pair(
            &mut acc,
            &mut plain,
            90_000_000,
            BUCKETS as i16 + 9,
            &mut dense_left,
        );
        assert!(matches!(acc, AccumHist::Sparse { obs: 21, .. }));
        assert_eq!(dense_left, 1);

        let v0 = BOUNDS[0];
        let s0 = slot(v0);
        for _ in 21..(DENSE_PROMOTE_MIN_COUNT as usize - 1) {
            push_pair(&mut acc, &mut plain, v0, s0, &mut dense_left);
        }
        assert!(matches!(acc, AccumHist::Sparse { obs: 63, .. }));
        assert_eq!(dense_left, 1);

        push_pair(&mut acc, &mut plain, 12, -50, &mut dense_left);
        assert!(matches!(acc, AccumHist::Sparse { obs: 64, .. }));
        assert_eq!(dense_left, 1);

        let trigger_v = BOUNDS[400];
        push_pair(
            &mut acc,
            &mut plain,
            trigger_v,
            slot(trigger_v),
            &mut dense_left,
        );
        assert!(matches!(acc, AccumHist::Dense(_)));
        assert_eq!(dense_left, 0);

        for (v, s) in [
            (5, -75),
            (25, -10),
            (80, -1),
            (BOUNDS[0], 0),
            (BOUNDS[20], slot(BOUNDS[20])),
            (BOUNDS[BUCKETS - 1], (BUCKETS - 1) as i16),
            (60_000_000, BUCKETS as i16),
            (80_000_000, BUCKETS as i16 + 5),
            (120_000_000, UNDER - 1),
            (-5, UNDER),
            (LIMIT + 99, OVER),
        ] {
            push_pair(&mut acc, &mut plain, v, s, &mut dense_left);
        }

        let mut acc_bytes = Vec::new();
        let mut plain_bytes = Vec::new();
        assert!(acc.encode_into(&mut acc_bytes));
        assert!(plain.encode_into(&mut plain_bytes));
        assert_eq!(acc_bytes, plain_bytes);
        assert_eq!(acc.to_bytes(), plain.to_bytes());
        assert_eq!(acc.count(), plain.count());
        assert_eq!(acc.into_hist(), plain);

        let empty_dense = AccumHist::Dense(DenseHist::from_hist(Hist::default()));
        let mut empty_out = Vec::new();
        assert!(!empty_dense.encode_into(&mut empty_out));
        assert!(empty_out.is_empty());
        assert_eq!(empty_dense.to_bytes(), None);
        assert_eq!(empty_dense.count(), 0);
        assert!(empty_dense.into_hist().is_empty());

        let mut clamped = DenseHist::from_hist(Hist::default());
        clamped.min = BOUNDS[7];
        clamped.max = BOUNDS[7];
        clamped.counts.as_mut().unwrap()[7] = u32::MAX;
        clamped.non_zero = 1;
        clamped.extra.push(Bucket::new(7, MAX_BUCKET_COUNT));
        let clamped_acc = AccumHist::Dense(clamped);
        let mut clamped_out = Vec::new();
        assert!(clamped_acc.encode_into(&mut clamped_out));
        let decoded = Hist::from_bytes(&clamped_out).unwrap();
        assert_eq!(decoded.buckets, vec![Bucket::new(7, MAX_BUCKET_COUNT)]);
        assert_eq!(clamped_acc.count(), MAX_BUCKET_COUNT);
        assert_eq!(
            clamped_acc.into_hist().buckets,
            vec![Bucket::new(7, MAX_BUCKET_COUNT)]
        );
    }

    #[test]
    fn dense_hist_u32_overflow_matches_hist_bit_identically() {
        let target_count = u64::from(u32::MAX) + 5;
        let v = BOUNDS[7];
        let over_s = BUCKETS as i16 + 5;

        let mut dense = DenseHist::from_hist(Hist {
            under: 1,
            over: 2,
            min: 25,
            max: 80_000_000,
            buckets: vec![Bucket::new(-10, 3), Bucket::new(over_s, 4)],
            frac: None,
        });
        dense.counts.as_mut().unwrap()[7] = u32::MAX - 2;
        dense.non_zero = 1;
        for _ in 0..7 {
            dense.add_slot(v, 7);
        }
        assert_eq!(dense.counts.as_ref().unwrap()[7], u32::MAX);
        assert_eq!(
            dense.extra,
            vec![
                Bucket::new(-10, 3),
                Bucket::new(7, 5),
                Bucket::new(over_s, 4),
            ]
        );

        let plain = Hist {
            under: 1,
            over: 2,
            min: 25,
            max: 80_000_000,
            buckets: vec![
                Bucket::new(-10, 3),
                Bucket::new(7, target_count),
                Bucket::new(over_s, 4),
            ],
            frac: None,
        };
        let mut dense_bytes = Vec::new();
        let mut plain_bytes = Vec::new();
        assert!(dense.encode_into(&mut dense_bytes));
        assert!(plain.encode_into(&mut plain_bytes));
        assert_eq!(dense_bytes, plain_bytes);
        assert_eq!(dense.count(), plain.count());
        assert_eq!(dense.into_hist(), plain);

        let mut promoted = DenseHist::from_hist(plain.clone());
        assert_eq!(promoted.counts.as_ref().unwrap()[7], u32::MAX);
        assert_eq!(
            promoted.extra,
            vec![
                Bucket::new(-10, 3),
                Bucket::new(7, 5),
                Bucket::new(over_s, 4),
            ]
        );
        promoted.add_slot(v, 7);
        promoted.add_slot(v, 7);
        let mut plain_plus = plain;
        plain_plus.add_slot(v, 7);
        plain_plus.add_slot(v, 7);
        let mut promoted_bytes = Vec::new();
        let mut plain_plus_bytes = Vec::new();
        assert!(promoted.encode_into(&mut promoted_bytes));
        assert!(plain_plus.encode_into(&mut plain_plus_bytes));
        assert_eq!(promoted_bytes, plain_plus_bytes);
        assert_eq!(promoted.count(), plain_plus.count());
        assert_eq!(promoted.into_hist(), plain_plus);

        let mut sat = DenseHist::from_hist(Hist {
            under: 0,
            over: 0,
            min: v,
            max: v,
            buckets: vec![Bucket::new(7, MAX_BUCKET_COUNT)],
            frac: None,
        });
        for _ in 0..3 {
            sat.add_slot(v, 7);
        }
        let sat_plain = Hist {
            under: 0,
            over: 0,
            min: v,
            max: v,
            buckets: vec![Bucket::new(7, MAX_BUCKET_COUNT)],
            frac: None,
        };
        let mut sat_bytes = Vec::new();
        let mut sat_plain_bytes = Vec::new();
        assert!(sat.encode_into(&mut sat_bytes));
        assert!(sat_plain.encode_into(&mut sat_plain_bytes));
        assert_eq!(sat_bytes, sat_plain_bytes);
        assert_eq!(sat.count(), MAX_BUCKET_COUNT);
        assert_eq!(sat.into_hist(), sat_plain);
    }

    fn raw_of(h: &Hist) -> RawHist {
        RawHist {
            under: h.under,
            over: h.over,
            min: h.min,
            max: h.max,
            buckets: h.buckets.clone(),
        }
    }

    fn accum_variants(h: &Hist) -> [AccumHist; 3] {
        [
            AccumHist::Sparse {
                hist: raw_of(h),
                obs: 0,
            },
            AccumHist::SparseCapped(raw_of(h)),
            AccumHist::Dense(DenseHist::from_hist(h.clone())),
        ]
    }

    #[test]
    fn accum_hist_is_empty_and_max_match_hist() {
        let mut hists = vec![Hist::default()];
        let mut under_only = Hist::default();
        under_only.add(-5);
        hists.push(under_only);

        let mut over_only = Hist::default();
        over_only.add(LIMIT + 50);
        hists.push(over_only);

        let mut neg_slot = Hist::default();
        neg_slot.add(25);
        hists.push(neg_slot);

        let mut in_range = Hist::default();
        in_range.add(BOUNDS[42]);
        hists.push(in_range);

        let mut overflow_slot = Hist::default();
        overflow_slot.add(80_000_000);
        hists.push(overflow_slot);

        let mut all_kinds = Hist::default();
        for v in [
            -(LIMIT + 10),
            0,
            12,
            BOUNDS[0],
            BOUNDS[BUCKETS - 1],
            90_000_000,
            LIMIT + 10,
        ] {
            all_kinds.add(v);
        }
        hists.push(all_kinds);

        for h in &hists {
            for acc in accum_variants(h) {
                assert_eq!(acc.is_empty(), h.is_empty());
                assert_eq!(acc.max(), h.max);
            }
        }
    }

    #[test]
    fn accum_hist_encode_into_matches_to_bytes_all_variants() {
        let empty = Hist::default();
        for acc in accum_variants(&empty) {
            let mut out = vec![0xAA, 0xBB];
            assert!(!acc.encode_into(&mut out));
            assert_eq!(out, vec![0xAA, 0xBB]);
            assert_eq!(acc.to_bytes(), None);
        }

        let mut populated = Hist::default();
        for v in [
            -10,
            0,
            15,
            BOUNDS[0],
            BOUNDS[17],
            BOUNDS[BUCKETS - 1],
            70_000_000,
            LIMIT + 99,
        ] {
            populated.add(v);
        }
        let expected = populated.to_bytes().unwrap();
        for acc in accum_variants(&populated) {
            let mut out = vec![0xAA, 0xBB];
            assert!(acc.encode_into(&mut out));
            assert_eq!(&out[..2], &[0xAA, 0xBB]);
            assert_eq!(&out[2..], expected.as_slice());
            assert_eq!(acc.to_bytes().as_deref(), Some(expected.as_slice()));
        }
    }

    #[test]
    fn accum_hist_merge_matches_hist_all_variant_pairs() {
        let over_s = BUCKETS as i16 + 5;
        let overflow_count = u64::from(u32::MAX) + 5;
        let samples = [
            Hist::default(),
            Hist {
                under: 2,
                over: 3,
                min: -LIMIT,
                max: LIMIT,
                buckets: Vec::new(),
                frac: None,
            },
            Hist {
                under: 1,
                over: 0,
                min: 10,
                max: 2_000,
                buckets: vec![Bucket::new(-50, 2), Bucket::new(0, 3), Bucket::new(10, 4)],
                frac: None,
            },
            Hist {
                under: 0,
                over: 4,
                min: 20,
                max: 90_000_000,
                buckets: vec![
                    Bucket::new(-10, 5),
                    Bucket::new(5, 6),
                    Bucket::new(10, 7),
                    Bucket::new(20, 8),
                    Bucket::new(BUCKETS as i16 - 1, 9),
                    Bucket::new(over_s, 11),
                ],
                frac: None,
            },
            Hist {
                under: 0,
                over: 0,
                min: BOUNDS[7],
                max: 120_000_000,
                buckets: vec![
                    Bucket::new(7, overflow_count),
                    Bucket::new(10, MAX_BUCKET_COUNT - 2),
                    Bucket::new(over_s + 3, 2),
                ],
                frac: None,
            },
            Hist {
                under: 0,
                over: 0,
                min: BOUNDS[7],
                max: BOUNDS[10],
                buckets: vec![Bucket::new(7, 12), Bucket::new(10, 5)],
                frac: None,
            },
        ];

        for lhs_h in &samples {
            for rhs_h in &samples {
                let mut expected = lhs_h.clone();
                expected.merge(rhs_h);
                let expected_bytes = expected.to_bytes();
                let rhs_variants = accum_variants(rhs_h);
                for (li, mut lhs) in accum_variants(lhs_h).into_iter().enumerate() {
                    let was_sparse = matches!(lhs, AccumHist::Sparse { .. });
                    let was_capped = matches!(lhs, AccumHist::SparseCapped(_));
                    for rhs in &rhs_variants {
                        let mut actual = lhs.clone();
                        actual.merge(rhs);
                        if was_sparse {
                            assert!(
                                matches!(actual, AccumHist::Sparse { .. })
                                    || (expected.frac.is_some()
                                        && matches!(actual, AccumHist::Weighted(_)))
                            );
                        } else if was_capped {
                            assert!(
                                matches!(actual, AccumHist::SparseCapped(_))
                                    || (expected.frac.is_some()
                                        && matches!(actual, AccumHist::Weighted(_)))
                            );
                        }
                        assert_eq!(actual.is_empty(), expected.is_empty());
                        assert_eq!(actual.max(), expected.max);
                        assert_eq!(actual.count(), expected.count());
                        assert_eq!(actual.to_bytes(), expected_bytes);
                        let mut encoded = Vec::new();
                        assert_eq!(actual.encode_into(&mut encoded), expected_bytes.is_some());
                        assert_eq!(
                            (!encoded.is_empty()).then_some(encoded),
                            expected_bytes,
                            "li={li}"
                        );
                        assert_eq!(actual.into_hist(), expected);
                    }
                    lhs.merge(&rhs_variants[2]);
                    assert_eq!(lhs.to_bytes(), expected_bytes);
                    assert_eq!(lhs.into_hist(), expected);
                }
            }
        }
    }

    #[test]
    fn dense_hist_tracks_non_zero_across_mutations() {
        fn expected_non_zero(d: &DenseHist) -> u16 {
            d.counts
                .as_ref()
                .unwrap()
                .iter()
                .filter(|&&c| c != 0)
                .count() as u16
        }

        let mut empty = DenseHist::from_hist(Hist::default());
        assert_eq!(empty.non_zero, 0);
        assert!(empty.is_empty());
        let mut out = Vec::new();
        assert!(!empty.encode_into(&mut out));
        assert!(out.is_empty());

        let zero_in_range = DenseHist::from_hist(Hist {
            buckets: vec![Bucket::new(5, 0)],
            ..Hist::default()
        });
        assert_eq!(zero_in_range.non_zero, 0);
        assert_eq!(zero_in_range.non_zero, expected_non_zero(&zero_in_range));
        assert!(zero_in_range.is_empty());

        let mut under_only = DenseHist::from_hist(Hist::default());
        under_only.add_slot(0, UNDER);
        assert_eq!(under_only.non_zero, 0);
        assert!(!under_only.is_empty());

        let mut over_only = DenseHist::from_hist(Hist::default());
        over_only.add_slot(LIMIT + 1, OVER);
        assert_eq!(over_only.non_zero, 0);
        assert!(!over_only.is_empty());

        let mut extra_only = DenseHist::from_hist(Hist::default());
        extra_only.add_slot(12, -10);
        assert_eq!(extra_only.non_zero, 0);
        assert!(!extra_only.is_empty());

        empty.add_slot(BOUNDS[3], 3);
        assert_eq!(empty.non_zero, 1);
        assert!(!empty.is_empty());

        let over_s = BUCKETS as i16 + 5;
        let overflow_count = u64::from(u32::MAX) + 5;
        let mut plain = Hist {
            under: 1,
            over: 2,
            min: 25,
            max: 80_000_000,
            buckets: vec![
                Bucket::new(-10, 3),
                Bucket::new(0, 2),
                Bucket::new(7, overflow_count),
                Bucket::new(BUCKETS as i16 - 1, 4),
                Bucket::new(over_s, 6),
            ],
            frac: None,
        };
        let mut dense = DenseHist::from_hist(plain.clone());
        assert_eq!(dense.non_zero, 3);
        assert_eq!(dense.non_zero, expected_non_zero(&dense));
        assert!(!dense.is_empty());

        for (v, s) in [
            (0, UNDER),
            (LIMIT + 10, OVER),
            (12, -10),
            (90_000_000, over_s),
        ] {
            dense.add_slot(v, s);
            plain.add_slot(v, s);
            assert_eq!(dense.non_zero, 3);
            assert_eq!(dense.non_zero, expected_non_zero(&dense));
        }

        dense.add_slot(BOUNDS[12], 12);
        plain.add_slot(BOUNDS[12], 12);
        assert_eq!(dense.non_zero, 4);

        dense.add_slot(BOUNDS[12], 12);
        plain.add_slot(BOUNDS[12], 12);
        assert_eq!(dense.non_zero, 4);

        dense.add_slot(BOUNDS[7], 7);
        plain.add_slot(BOUNDS[7], 7);
        assert_eq!(dense.non_zero, 4);
        assert_eq!(dense.counts.as_ref().unwrap()[7], u32::MAX);
        assert_eq!(dense.non_zero, expected_non_zero(&dense));

        let empty_hist = Hist::default();
        dense.merge_hist(&empty_hist);
        assert_eq!(dense.non_zero, 4);

        dense.merge_hist(&Hist {
            buckets: vec![Bucket::new(19, 0)],
            ..Hist::default()
        });
        assert_eq!(dense.non_zero, 4);
        assert_eq!(dense.non_zero, expected_non_zero(&dense));

        let other_hist = Hist {
            min: BOUNDS[12],
            max: BOUNDS[25],
            buckets: vec![
                Bucket::new(-5, 1),
                Bucket::new(12, 3),
                Bucket::new(20, 4),
                Bucket::new(25, u64::from(u32::MAX) + 3),
            ],
            ..Hist::default()
        };
        dense.merge_hist(&other_hist);
        plain.merge(&other_hist);
        assert_eq!(dense.non_zero, 6);
        assert_eq!(dense.non_zero, expected_non_zero(&dense));

        let empty_dense = DenseHist::from_hist(Hist::default());
        dense.merge_dense(&empty_dense);
        assert_eq!(dense.non_zero, 6);

        let other_plain = Hist {
            min: BOUNDS[20],
            max: 100_000_000,
            buckets: vec![
                Bucket::new(20, 2),
                Bucket::new(30, 5),
                Bucket::new(over_s + 4, 7),
            ],
            ..Hist::default()
        };
        let other_dense = DenseHist::from_hist(other_plain.clone());
        assert_eq!(other_dense.non_zero, 2);
        dense.merge_dense(&other_dense);
        plain.merge(&other_plain);
        assert_eq!(dense.non_zero, 7);
        assert_eq!(dense.non_zero, expected_non_zero(&dense));
        assert!(!dense.is_empty());

        let mut dense_bytes = Vec::new();
        assert!(dense.encode_into(&mut dense_bytes));
        assert_eq!(Some(dense_bytes), plain.to_bytes());
        assert_eq!(dense.into_hist(), plain);
    }

    #[test]
    fn v4_weighted_hist_roundtrips_forwards_and_computes_exact_quantiles() {
        let mut h = Hist::default();
        h.add_weight(0, 1.5);
        h.add_weight(100, 2.5);
        h.add_weight(1_000, 1.25);
        h.add_weight(5_000, 0.0);
        h.add_weight(5_000, f64::NAN);
        h.add_weight(5_000, -1.0);
        let blob = h.to_bytes().expect("v4 blob");
        assert_eq!(blob[0], VERSION_V4);
        assert_eq!(Hist::packed_max(&blob), Some(1_000));
        assert!(Hist::can_forward(&blob));
        assert!(matches!(
            Hist::decode_or_forward(&blob),
            Some(DecodedHist::Forward(b)) if b == blob.as_slice()
        ));
        let decoded = Hist::from_bytes(&blob).expect("decode v4");
        assert_eq!(decoded, h);
        assert!((decoded.count_f64() - 5.25).abs() < 1e-12);
        assert_eq!(decoded.quantile(0.0), Some(0.0));
        assert_eq!(decoded.quantile(1.0), Some(1_000.0));
        assert_eq!(decoded.quantile(0.25), Some(0.0));
        let q50 = decoded.quantile(0.5).unwrap();
        assert!((q50 - bucket_midpoint(slot(100))).abs() < 1e-9);
        let q95 = decoded.quantile(0.95).unwrap();
        assert_eq!(q95, 1_000.0);

        let mut int_h = Hist::default();
        int_h.add_weight(100, 2.0);
        assert_eq!(int_h.to_bytes().unwrap()[0], VERSION_V3);
        let mut merged = int_h.clone();
        merged.merge(&h);
        assert!((merged.count_f64() - 7.25).abs() < 1e-12);
        assert_eq!(merged.to_bytes().unwrap()[0], VERSION_V4);
        let mut via_bytes = int_h;
        assert!(via_bytes.merge_bytes(&blob));
        assert_eq!(via_bytes.to_bytes(), merged.to_bytes());

        let mut acc = AccumHist::default();
        let mut left = 1usize;
        for i in 0..DENSE_PROMOTE_MIN_COUNT as i64 {
            let v = BOUNDS[(i as usize % 20) * 10];
            acc.add_slot_weight_budget(v, slot(v), 1.0, &mut left);
        }
        assert!(matches!(acc, AccumHist::Dense(_)));
        acc.add_slot_weight_budget(1_000, slot(1_000), 1.5, &mut left);
        assert!(matches!(acc, AccumHist::Weighted(_)));
        let encoded = acc.to_bytes().unwrap();
        assert_eq!(encoded[0], VERSION_V4);
        assert!((acc.count_f64() - (DENSE_PROMOTE_MIN_COUNT as f64 + 1.5)).abs() < 1e-12);
        assert_eq!(left, 0);

        let mut huge = Hist::default();
        huge.add_weight(100, (MAX_BUCKET_COUNT + 10) as f64);
        assert_eq!(huge.to_bytes().unwrap()[0], VERSION_V4);
        assert_eq!(huge.count_f64(), (MAX_BUCKET_COUNT + 10) as f64);

        let mut bad_neg = blob.clone();
        bad_neg[1..9].copy_from_slice(&(-1.0f64).to_le_bytes());
        assert!(Hist::from_bytes(&bad_neg).is_none());
        let mut bad_neg_zero = blob.clone();
        bad_neg_zero[1..9].copy_from_slice(&(-0.0f64).to_le_bytes());
        assert!(Hist::from_bytes(&bad_neg_zero).is_none());
        let mut bad_nan = blob.clone();
        bad_nan[1..9].copy_from_slice(&f64::NAN.to_le_bytes());
        assert!(Hist::from_bytes(&bad_nan).is_none());
    }
}
