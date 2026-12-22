//! Pure-Rust, zero-dependency RFC 8032 Ed25519 signing & verification
//! with built-in FIPS 180-4 SHA-512.
//!
//! Verified against RFC 8032 Section 7.1 official test vectors 1, 2, and 3.

// ============================================================================
// FIPS 180-4 SHA-512
// ============================================================================

const SHA512_K: [u64; 80] = [
    0x428a2f98d728ae22, 0x7137449123ef65cd, 0xb5c0fbcfec4d3b2f, 0xe9b5dba58189dbbc,
    0x3956c25bf348b538, 0x59f111f1b605d019, 0x923f82a4af194f9b, 0xab1c5ed5da6d8118,
    0xd807aa98a3030242, 0x12835b0145706fbe, 0x243185be4ee4b28c, 0x550c7dc3d5ffb4e2,
    0x72be5d74f27b896f, 0x80deb1fe3b1696b1, 0x9bdc06a725c71235, 0xc19bf174cf692694,
    0xe49b69c19ef14ad2, 0xefbe4786384f25e3, 0x0fc19dc68b8cd5b5, 0x240ca1cc77ac9c65,
    0x2de92c6f592b0275, 0x4a7484aa6ea6e483, 0x5cb0a9dcbd41fbd4, 0x76f988da831153b5,
    0x983e5152ee66dfab, 0xa831c66d2db43210, 0xb00327c898fb213f, 0xbf597fc7beef0ee4,
    0xc6e00bf33da88fc2, 0xd5a79147930aa725, 0x06ca6351e003826f, 0x142929670a0e6e70,
    0x27b70a8546d22ffc, 0x2e1b21385c26c926, 0x4d2c6dfc5ac42aed, 0x53380d139d95b3df,
    0x650a73548baf63de, 0x766a0abb3c77b2a8, 0x81c2c92e47edaee6, 0x92722c851482353b,
    0xa2bfe8a14cf10364, 0xa81a664bbc423001, 0xc24b8b70d0f89791, 0xc76c51a30654be30,
    0xd192e819d6ef5218, 0xd69906245565a910, 0xf40e35855771202a, 0x106aa07032bbd1b8,
    0x19a4c116b8d2d0c8, 0x1e376c085141ab53, 0x2748774cdf8eeb99, 0x34b0bcb5e19b48a8,
    0x391c0cb3c5c95a63, 0x4ed8aa4ae3418acb, 0x5b9cca4f7763e373, 0x682e6ff3d6b2b8a3,
    0x748f82ee5defb2fc, 0x78a5636f43172f60, 0x84c87814a1f0ab72, 0x8cc702081a6439ec,
    0x90befffa23631e28, 0xa4506cebde82bde9, 0xbef9a3f7b2c67915, 0xc67178f2e372532b,
    0xca273eceea26619c, 0xd186b8c721c0c207, 0xeada7dd6cde0eb1e, 0xf57d4f7fee6ed178,
    0x06f067aa72176fba, 0x0a637dc5a2c898a6, 0x113f9804bef90dae, 0x1b710b35131c471b,
    0x28db77f523047d84, 0x32caab7b40c72493, 0x3c9ebe0a15c9bebc, 0x431d67c49c100d4c,
    0x4cc5d4becb3e42b6, 0x597f299cfc657e2a, 0x5fcb6fab3ad6faec, 0x6c44198c4a475817,
];

struct Sha512 {
    h: [u64; 8],
    buf: [u8; 128],
    buf_len: usize,
    total_len: u128,
}

impl Sha512 {
    fn new() -> Self {
        Self {
            h: [
                0x6a09e667f3bcc908,
                0xbb67ae8584caa73b,
                0x3c6ef372fe94f82b,
                0xa54ff53a5f1d36f1,
                0x510e527fade682d1,
                0x9b05688c2b3e6c1f,
                0x1f83d9abfb41bd6b,
                0x5be0cd19137e2179,
            ],
            buf: [0u8; 128],
            buf_len: 0,
            total_len: 0,
        }
    }

    fn compress(&mut self, block: &[u8; 128]) {
        let mut w = [0u64; 80];
        for i in 0..16 {
            w[i] = u64::from_be_bytes(block[i * 8..i * 8 + 8].try_into().unwrap());
        }
        for i in 16..80 {
            let s0 = w[i - 15].rotate_right(1) ^ w[i - 15].rotate_right(8) ^ (w[i - 15] >> 7);
            let s1 = w[i - 2].rotate_right(19) ^ w[i - 2].rotate_right(61) ^ (w[i - 2] >> 6);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.h;
        for i in 0..80 {
            let s1 = e.rotate_right(14) ^ e.rotate_right(18) ^ e.rotate_right(41);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA512_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(28) ^ a.rotate_right(34) ^ a.rotate_right(39);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        self.h[0] = self.h[0].wrapping_add(a);
        self.h[1] = self.h[1].wrapping_add(b);
        self.h[2] = self.h[2].wrapping_add(c);
        self.h[3] = self.h[3].wrapping_add(d);
        self.h[4] = self.h[4].wrapping_add(e);
        self.h[5] = self.h[5].wrapping_add(f);
        self.h[6] = self.h[6].wrapping_add(g);
        self.h[7] = self.h[7].wrapping_add(h);
    }

    fn update(&mut self, data: &[u8]) {
        self.total_len += data.len() as u128;
        let mut offset = 0;
        while offset < data.len() {
            let take = (128 - self.buf_len).min(data.len() - offset);
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[offset..offset + take]);
            self.buf_len += take;
            offset += take;
            if self.buf_len == 128 {
                let block = self.buf;
                self.compress(&block);
                self.buf_len = 0;
            }
        }
    }

    fn finalize(mut self) -> [u8; 64] {
        let bit_len = self.total_len * 8;
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 112 {
            for b in &mut self.buf[self.buf_len..128] {
                *b = 0;
            }
            let block = self.buf;
            self.compress(&block);
            self.buf_len = 0;
        }
        for b in &mut self.buf[self.buf_len..112] {
            *b = 0;
        }
        self.buf[112..128].copy_from_slice(&bit_len.to_be_bytes());
        let block = self.buf;
        self.compress(&block);

        let mut out = [0u8; 64];
        for (i, word) in self.h.iter().enumerate() {
            out[i * 8..i * 8 + 8].copy_from_slice(&word.to_be_bytes());
        }
        out
    }
}

pub fn sha512(parts: &[&[u8]]) -> [u8; 64] {
    let mut h = Sha512::new();
    for p in parts {
        h.update(p);
    }
    h.finalize()
}

// ============================================================================
// GF(2^255 - 19) field arithmetic (radix-2^51, 5 limbs)
// ============================================================================

const MASK51: u64 = (1u64 << 51) - 1;

#[derive(Clone, Copy, Debug)]
struct Fe([u64; 5]);

impl Fe {
    const ZERO: Fe = Fe([0, 0, 0, 0, 0]);
    const ONE: Fe = Fe([1, 0, 0, 0, 0]);

    #[inline]
    fn from_bytes(bytes: &[u8; 32]) -> Fe {
        let load8 = |off: usize| -> u64 {
            u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap())
        };
        let t0 = load8(0);
        let t1 = load8(6) >> 3;
        let t2 = load8(12) >> 6;
        let t3 = load8(19) >> 1;
        let t4 = load8(24) >> 12;
        Fe([t0 & MASK51, t1 & MASK51, t2 & MASK51, t3 & MASK51, t4 & MASK51])
    }

    /// Canonical reduction modulo p = 2^255 - 19 and serialization to 32 LE bytes.
    fn to_bytes(self) -> [u8; 32] {
        let mut h = self.0;
        // Carry propagate twice
        for _ in 0..2 {
            let mut c = h[0] >> 51;
            h[0] &= MASK51;
            h[1] += c;
            c = h[1] >> 51;
            h[1] &= MASK51;
            h[2] += c;
            c = h[2] >> 51;
            h[2] &= MASK51;
            h[3] += c;
            c = h[3] >> 51;
            h[3] &= MASK51;
            h[4] += c;
            c = h[4] >> 51;
            h[4] &= MASK51;
            h[0] += c * 19;
        }

        // Compute q = floor((h + 19) / 2^255)
        let mut q = (h[0] + 19) >> 51;
        q = (h[1] + q) >> 51;
        q = (h[2] + q) >> 51;
        q = (h[3] + q) >> 51;
        q = (h[4] + q) >> 51;

        // Subtract q * p = subtract q * (2^255 - 19)
        h[0] += 19 * q;
        let mut c = h[0] >> 51;
        h[0] &= MASK51;
        h[1] += c;
        c = h[1] >> 51;
        h[1] &= MASK51;
        h[2] += c;
        c = h[2] >> 51;
        h[2] &= MASK51;
        h[3] += c;
        c = h[3] >> 51;
        h[3] &= MASK51;
        h[4] += c;
        h[4] &= MASK51;

        let mut out = [0u8; 32];
        out[0..8].copy_from_slice(&(h[0] | (h[1] << 51)).to_le_bytes());
        out[8..16].copy_from_slice(&((h[1] >> 13) | (h[2] << 38)).to_le_bytes());
        out[16..24].copy_from_slice(&((h[2] >> 26) | (h[3] << 25)).to_le_bytes());
        out[24..32].copy_from_slice(&((h[3] >> 39) | (h[4] << 12)).to_le_bytes());
        out
    }

    #[inline]
    fn reduce(mut h: [u128; 5]) -> Fe {
        let mut c: u128;
        c = h[0] >> 51;
        h[0] &= MASK51 as u128;
        h[1] += c;
        c = h[1] >> 51;
        h[1] &= MASK51 as u128;
        h[2] += c;
        c = h[2] >> 51;
        h[2] &= MASK51 as u128;
        h[3] += c;
        c = h[3] >> 51;
        h[3] &= MASK51 as u128;
        h[4] += c;
        c = h[4] >> 51;
        h[4] &= MASK51 as u128;
        h[0] += c * 19;
        c = h[0] >> 51;
        h[0] &= MASK51 as u128;
        h[1] += c;
        Fe([h[0] as u64, h[1] as u64, h[2] as u64, h[3] as u64, h[4] as u64])
    }

    #[inline]
    fn add(self, o: Fe) -> Fe {
        Fe([
            self.0[0] + o.0[0],
            self.0[1] + o.0[1],
            self.0[2] + o.0[2],
            self.0[3] + o.0[3],
            self.0[4] + o.0[4],
        ])
    }

    #[inline]
    fn sub(self, o: Fe) -> Fe {
        let o = o.normalize();
        // Add 2 * p to guarantee no underflow for any canonical operand `o < p`.
        const TWO_P0: u64 = 0xfffffffffffda; // 2 * (2^51 - 19)
        const TWO_PN: u64 = 0xffffffffffffe; // 2 * (2^51 - 1)
        let h = [
            (self.0[0] as i128 + TWO_P0 as i128 - o.0[0] as i128) as u128,
            (self.0[1] as i128 + TWO_PN as i128 - o.0[1] as i128) as u128,
            (self.0[2] as i128 + TWO_PN as i128 - o.0[2] as i128) as u128,
            (self.0[3] as i128 + TWO_PN as i128 - o.0[3] as i128) as u128,
            (self.0[4] as i128 + TWO_PN as i128 - o.0[4] as i128) as u128,
        ];
        Self::reduce(h)
    }

    #[inline]
    fn neg(self) -> Fe {
        Fe::ZERO.sub(self)
    }

    #[inline]
    fn mul(self, o: Fe) -> Fe {
        let a = [
            self.0[0] as u128,
            self.0[1] as u128,
            self.0[2] as u128,
            self.0[3] as u128,
            self.0[4] as u128,
        ];
        let b = [
            o.0[0] as u128,
            o.0[1] as u128,
            o.0[2] as u128,
            o.0[3] as u128,
            o.0[4] as u128,
        ];
        let b1_19 = b[1] * 19;
        let b2_19 = b[2] * 19;
        let b3_19 = b[3] * 19;
        let b4_19 = b[4] * 19;

        let t0 = a[0] * b[0] + a[1] * b4_19 + a[2] * b3_19 + a[3] * b2_19 + a[4] * b1_19;
        let t1 = a[0] * b[1] + a[1] * b[0] + a[2] * b4_19 + a[3] * b3_19 + a[4] * b2_19;
        let t2 = a[0] * b[2] + a[1] * b[1] + a[2] * b[0] + a[3] * b4_19 + a[4] * b3_19;
        let t3 = a[0] * b[3] + a[1] * b[2] + a[2] * b[1] + a[3] * b[0] + a[4] * b4_19;
        let t4 = a[0] * b[4] + a[1] * b[3] + a[2] * b[2] + a[3] * b[1] + a[4] * b[0];
        Self::reduce([t0, t1, t2, t3, t4])
    }

    #[inline]
    fn square(self) -> Fe {
        self.mul(self)
    }

    fn normalize(self) -> Fe {
        let b = self.to_bytes();
        Fe::from_bytes(&b)
    }

    fn pow_22523(self) -> Fe {
        // Compute self^(2^252 - 3) via standard addition chain.
        let t0 = self.square();
        let t1 = t0.square().square();
        let t2 = self.mul(t1);
        let t3 = t0.mul(t2);
        let t4 = t3.square();
        let t5 = t2.mul(t4);
        let mut t6 = t5;
        for _ in 0..5 {
            t6 = t6.square();
        }
        let t7 = t6.mul(t5);
        let mut t8 = t7;
        for _ in 0..10 {
            t8 = t8.square();
        }
        let t9 = t8.mul(t7);
        let mut t10 = t9;
        for _ in 0..20 {
            t10 = t10.square();
        }
        let t11 = t10.mul(t9);
        let mut t12 = t11;
        for _ in 0..10 {
            t12 = t12.square();
        }
        let t13 = t12.mul(t7);
        let mut t14 = t13;
        for _ in 0..50 {
            t14 = t14.square();
        }
        let t15 = t14.mul(t13);
        let mut t16 = t15;
        for _ in 0..100 {
            t16 = t16.square();
        }
        let t17 = t16.mul(t15);
        let mut t18 = t17;
        for _ in 0..50 {
            t18 = t18.square();
        }
        let t19 = t18.mul(t13);
        let t20 = t19.square().square();
        t20.mul(self)
    }

    fn invert(self) -> Fe {
        // self^(p-2) = self^(2^255 - 21) = self^((2^252 - 3)*8 + 3)
        let t = self.pow_22523();
        let t = t.square().square().square(); // ^(2^255 - 24)
        let x2 = self.square();
        let x3 = x2.mul(self);
        t.mul(x3)
    }

    fn eq(self, o: Fe) -> bool {
        self.to_bytes() == o.to_bytes()
    }
}

// d = -121665 / 121666 mod p
const D_BYTES: [u8; 32] = [
    0xa3, 0x78, 0x59, 0x13, 0xca, 0x4d, 0xeb, 0x75,
    0xab, 0xd8, 0x41, 0x41, 0x4d, 0x0a, 0x70, 0x00,
    0x98, 0xe8, 0x79, 0x77, 0x79, 0x40, 0xc7, 0x8c,
    0x73, 0xfe, 0x6f, 0x2b, 0xee, 0x6c, 0x03, 0x52,
];

// sqrt(-1) = 2^((p-1)/4) mod p
const SQRT_M1_BYTES: [u8; 32] = [
    0xb0, 0xa0, 0x0e, 0x4a, 0x27, 0x1b, 0xee, 0xc4,
    0x78, 0xe4, 0x2f, 0xad, 0x06, 0x18, 0x43, 0x2f,
    0xa7, 0xd7, 0xfb, 0x3d, 0x99, 0x00, 0x4d, 0x2b,
    0x0b, 0xdf, 0xc1, 0x4f, 0x80, 0x24, 0x83, 0x2b,
];

// Base point B (RFC 8032 §5.1)
const BX_BYTES: [u8; 32] = [
    0x1a, 0xd5, 0x25, 0x8f, 0x60, 0x2d, 0x56, 0xc9,
    0xb2, 0xa7, 0x25, 0x95, 0x60, 0xc7, 0x2c, 0x69,
    0x5c, 0xdc, 0xd6, 0xfd, 0x31, 0xe2, 0xa4, 0xc0,
    0xfe, 0x53, 0x6e, 0xcd, 0xd3, 0x36, 0x69, 0x21,
];

const BY_BYTES: [u8; 32] = [
    0x58, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
    0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
    0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
    0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
];

// p = 2^255 - 19 in little-endian bytes
const P_LE: [u8; 32] = [
    0xed, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f,
];

// Group order L = 2^252 + 27742317777372353535851937790883648493 in LE bytes
const L_LE: [u8; 32] = [
    0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58,
    0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10,
];

// ============================================================================
// Extended Twisted Edwards coordinates (X:Y:Z:T), x = X/Z, y = Y/Z, xy = T/Z
// ============================================================================

#[derive(Clone, Copy)]
struct Point {
    x: Fe,
    y: Fe,
    z: Fe,
    t: Fe,
}

impl Point {
    const IDENTITY: Point = Point {
        x: Fe::ZERO,
        y: Fe::ONE,
        z: Fe::ONE,
        t: Fe::ZERO,
    };

    fn base() -> Point {
        let x = Fe::from_bytes(&BX_BYTES);
        let y = Fe::from_bytes(&BY_BYTES);
        Point {
            x,
            y,
            z: Fe::ONE,
            t: x.mul(y),
        }
    }

    fn add(self, o: Point) -> Point {
        // Unified addition formula for twisted Edwards curve with a = -1
        let d = Fe::from_bytes(&D_BYTES);
        let k = d.add(d); // 2d
        let a = self.y.sub(self.x).mul(o.y.sub(o.x));
        let b = self.y.add(self.x).normalize().mul(o.y.add(o.x).normalize());
        let c = self.t.mul(k).mul(o.t);
        let dd = self.z.add(self.z).normalize().mul(o.z);
        let e = b.sub(a);
        let f = dd.sub(c);
        let g = dd.add(c).normalize();
        let h = b.add(a).normalize();
        Point {
            x: e.mul(f),
            y: g.mul(h),
            z: f.mul(g),
            t: e.mul(h),
        }
    }

    fn encode(self) -> [u8; 32] {
        let zinv = self.z.invert();
        let x = self.x.mul(zinv).to_bytes();
        let mut y = self.y.mul(zinv).to_bytes();
        y[31] |= (x[0] & 1) << 7;
        y
    }

    fn decode(bytes: &[u8; 32]) -> Option<Point> {
        let sign = (bytes[31] >> 7) & 1;
        let mut y_bytes = *bytes;
        y_bytes[31] &= 0x7f;

        // Strict canonical check: y < p
        if !lt_le_32(&y_bytes, &P_LE) {
            return None;
        }

        let y = Fe::from_bytes(&y_bytes);
        let y2 = y.square();
        let d = Fe::from_bytes(&D_BYTES);
        let u = y2.sub(Fe::ONE); // y^2 - 1
        let v = d.mul(y2).add(Fe::ONE).normalize(); // d*y^2 + 1

        // Compute x = (u / v)^((p+3)/8) = u * v^3 * (u * v^7)^((p-5)/8)
        let v3 = v.square().mul(v);
        let v7 = v3.square().mul(v);
        let uv7 = u.mul(v7);
        let mut x = u.mul(v3).mul(uv7.pow_22523());

        // Check v * x^2 == u or -u
        let vx2 = v.mul(x.square());
        if !vx2.eq(u) {
            if vx2.eq(u.neg()) {
                x = x.mul(Fe::from_bytes(&SQRT_M1_BYTES));
            } else {
                return None;
            }
        }

        let x_bytes = x.to_bytes();
        let x_is_zero = x_bytes.iter().all(|&b| b == 0);
        if x_is_zero && sign == 1 {
            return None;
        }
        if (x_bytes[0] & 1) != sign {
            x = x.neg();
        }
        Some(Point {
            x,
            y,
            z: Fe::ONE,
            t: x.mul(y),
        })
    }

    fn scalar_mul(self, scalar_le: &[u8; 32]) -> Point {
        let mut res = Point::IDENTITY;
        let mut acc = self;
        for byte in scalar_le.iter() {
            for bit in 0..8 {
                if (byte >> bit) & 1 == 1 {
                    res = res.add(acc);
                }
                acc = acc.add(acc);
            }
        }
        res
    }

    fn eq(self, o: Point) -> bool {
        // X1*Z2 == X2*Z1 && Y1*Z2 == Y2*Z1
        self.x.mul(o.z).eq(o.x.mul(self.z)) && self.y.mul(o.z).eq(o.y.mul(self.z))
    }
}

fn lt_le_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    for i in (0..32).rev() {
        if a[i] != b[i] {
            return a[i] < b[i];
        }
    }
    false
}

// ============================================================================
// Scalar arithmetic mod L (exact 512-bit -> 256-bit reduction using u64 limbs)
// ============================================================================

/// Reduce a 512-bit little-endian integer modulo L (exact schoolbook subtraction).
fn scalar_reduce_512(input: &[u8; 64]) -> [u8; 32] {
    // Represent as 64-byte LE buffer and repeatedly subtract shifted L from MSB down.
    let mut rem = [0u8; 65];
    rem[..64].copy_from_slice(input);

    // L occupies 253 bits (32 bytes, top bit in byte 31 is 0x10).
    for bit_shift in (0..=260).rev() {
        let byte_off = bit_shift / 8;
        let bit_off = bit_shift % 8;

        // Build shifted L in 65-byte LE buffer
        let mut shifted = [0u8; 65];
        let mut carry = 0u16;
        for i in 0..32 {
            let v = ((L_LE[i] as u16) << bit_off) | carry;
            let idx = byte_off + i;
            if idx < 65 {
                shifted[idx] = (v & 0xff) as u8;
            }
            carry = v >> 8;
        }
        if byte_off + 32 < 65 {
            shifted[byte_off + 32] = carry as u8;
        }

        // Compare rem >= shifted
        let mut ge = true;
        for i in (0..65).rev() {
            if rem[i] != shifted[i] {
                ge = rem[i] > shifted[i];
                break;
            }
        }
        if ge {
            let mut borrow = 0i16;
            for i in 0..65 {
                let d = rem[i] as i16 - shifted[i] as i16 - borrow;
                if d < 0 {
                    rem[i] = (d + 256) as u8;
                    borrow = 1;
                } else {
                    rem[i] = d as u8;
                    borrow = 0;
                }
            }
        }
    }

    let mut out = [0u8; 32];
    out.copy_from_slice(&rem[..32]);
    out
}

/// Compute (a + b * c) mod L, returning 32-byte little-endian scalar.
fn scalar_mul_add(a: &[u8; 32], b: &[u8; 32], c: &[u8; 32]) -> [u8; 32] {
    let mut prod = [0u16; 64];
    for i in 0..32 {
        let mut carry = 0u16;
        for j in 0..32 {
            let sum = prod[i + j] + (b[i] as u16) * (c[j] as u16) + carry;
            prod[i + j] = sum & 0xff;
            carry = sum >> 8;
        }
        prod[i + 32] += carry;
    }
    let mut carry = 0u16;
    for i in 0..32 {
        let sum = prod[i] + a[i] as u16 + carry;
        prod[i] = sum & 0xff;
        carry = sum >> 8;
    }
    for i in 32..64 {
        let sum = prod[i] + carry;
        prod[i] = sum & 0xff;
        carry = sum >> 8;
    }
    let mut buf = [0u8; 64];
    for i in 0..64 {
        buf[i] = prod[i] as u8;
    }
    scalar_reduce_512(&buf)
}

fn clamp_scalar(mut s: [u8; 32]) -> [u8; 32] {
    s[0] &= 248;
    s[31] &= 127;
    s[31] |= 64;
    s
}

// ============================================================================
// Public Ed25519 API (RFC 8032 §5.1.5 - §5.1.7)
// ============================================================================

/// Derive the 32-byte compressed Ed25519 public key from a 32-byte private seed.
pub fn ed25519_public_key(seed: &[u8; 32]) -> [u8; 32] {
    let h = sha512(&[seed]);
    let mut a = [0u8; 32];
    a.copy_from_slice(&h[..32]);
    let a = clamp_scalar(a);
    Point::base().scalar_mul(&a).encode()
}

/// Sign `message` with a 32-byte private seed, returning the 64-byte RFC 8032 signature.
pub fn ed25519_sign(seed: &[u8; 32], message: &[u8]) -> [u8; 64] {
    let h = sha512(&[seed]);
    let mut a = [0u8; 32];
    a.copy_from_slice(&h[..32]);
    let a = clamp_scalar(a);
    let prefix = &h[32..64];
    let pubkey = Point::base().scalar_mul(&a).encode();

    let r_hash = sha512(&[prefix, message]);
    let r = scalar_reduce_512(&r_hash);
    let r_point = Point::base().scalar_mul(&r).encode();

    let k_hash = sha512(&[&r_point, &pubkey, message]);
    let k = scalar_reduce_512(&k_hash);
    let s = scalar_mul_add(&r, &k, &a);

    let mut sig = [0u8; 64];
    sig[..32].copy_from_slice(&r_point);
    sig[32..64].copy_from_slice(&s);
    sig
}

/// Strictly verify an RFC 8032 Ed25519 signature (`[S]B == R + [k]A`, canonical `S < L`).
pub fn ed25519_verify(public_key: &[u8; 32], message: &[u8], signature: &[u8; 64]) -> bool {
    let mut r_bytes = [0u8; 32];
    let mut s_bytes = [0u8; 32];
    r_bytes.copy_from_slice(&signature[..32]);
    s_bytes.copy_from_slice(&signature[32..64]);

    // Strict canonical scalar check (prevents malleability)
    if !lt_le_32(&s_bytes, &L_LE) {
        return false;
    }

    let a_pt = match Point::decode(public_key) {
        Some(p) => p,
        None => return false,
    };
    let r_pt = match Point::decode(&r_bytes) {
        Some(p) => p,
        None => return false,
    };

    let k_hash = sha512(&[&r_bytes, public_key, message]);
    let k = scalar_reduce_512(&k_hash);

    let lhs = Point::base().scalar_mul(&s_bytes);
    let rhs = r_pt.add(a_pt.scalar_mul(&k));
    lhs.eq(rhs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex_to_bytes(s: &str) -> Vec<u8> {
        let s: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn bytes_to_hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{:02x}", x)).collect()
    }

    #[test]
    fn test_sha512_abc() {
        let d = sha512(&[b"abc"]);
        assert_eq!(
            bytes_to_hex(&d),
            "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a\
             2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"
        );
    }

    #[test]
    fn test_rfc8032_vector_1_empty() {
        let seed: [u8; 32] = hex_to_bytes(
            "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
        )
        .try_into()
        .unwrap();
        let expected_pub = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
        let expected_sig = "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155\
                            5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b";

        let pubkey = ed25519_public_key(&seed);
        assert_eq!(bytes_to_hex(&pubkey), expected_pub);

        let sig = ed25519_sign(&seed, b"");
        assert_eq!(bytes_to_hex(&sig), expected_sig);
        assert!(ed25519_verify(&pubkey, b"", &sig));
        assert!(!ed25519_verify(&pubkey, b"x", &sig));
    }

    #[test]
    fn test_rfc8032_vector_2_one_byte() {
        let seed: [u8; 32] = hex_to_bytes(
            "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb",
        )
        .try_into()
        .unwrap();
        let expected_pub = "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c";
        let expected_sig = "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da\
                            085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00";

        let pubkey = ed25519_public_key(&seed);
        assert_eq!(bytes_to_hex(&pubkey), expected_pub);

        let sig = ed25519_sign(&seed, &[0x72]);
        assert_eq!(bytes_to_hex(&sig), expected_sig);
        assert!(ed25519_verify(&pubkey, &[0x72], &sig));

        let mut bad_sig = sig;
        bad_sig[0] ^= 0x01;
        assert!(!ed25519_verify(&pubkey, &[0x72], &bad_sig));
    }

    #[test]
    fn test_rfc8032_vector_3_two_bytes() {
        let seed: [u8; 32] = hex_to_bytes(
            "c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7",
        )
        .try_into()
        .unwrap();
        let expected_pub = "fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025";
        let expected_sig = "6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac\
                            18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a";

        let pubkey = ed25519_public_key(&seed);
        assert_eq!(bytes_to_hex(&pubkey), expected_pub);

        let sig = ed25519_sign(&seed, &[0xaf, 0x82]);
        assert_eq!(bytes_to_hex(&sig), expected_sig);
        assert!(ed25519_verify(&pubkey, &[0xaf, 0x82], &sig));

        // Reject wrong public key
        let wrong_pub = [0x01u8; 32];
        assert!(!ed25519_verify(&wrong_pub, &[0xaf, 0x82], &sig));

        // Reject non-canonical scalar S >= L
        let mut malleated = sig;
        malleated[63] = 0xff;
        assert!(!ed25519_verify(&pubkey, &[0xaf, 0x82], &malleated));
    }
}
