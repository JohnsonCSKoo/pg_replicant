//! Medium dirty-rate guest: generate pseudo-text into a 256 KB buffer and LZ77-compress it,
//! 1 KB of input per step(), appending to a 256 KB output buffer. Emits a checksum of the
//! compressed output for each completed block, then regenerates the block. Halts after
//! `blocks` blocks. Writes are mostly sequential.
#[link(wasm_import_module = "env")]
extern "C" { fn out(v: i64); }

const N: usize = 256 * 1024;
const CHUNK: usize = 1024;
const WINDOW: usize = 4096;
const HBITS: usize = 14;

struct S {
    input: Vec<u8>, output: Vec<u8>, head: Vec<u32>,
    pos: usize, rng: u64, blocks_left: i64, block: u64,
}
static mut S_: Option<S> = None;

fn lcg(r: &mut u64) -> u64 { *r = r.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); *r >> 33 }

fn fill(s: &mut S) {
    const WORDS: [&[u8]; 16] = [b"the ", b"process ", b"row ", b"state ", b"replica ", b"of ", b"and ",
        b"commit ", b"page ", b"memory ", b"log ", b"wal ", b"quantum ", b"node ", b"fence ", b"epoch "];
    let mut i = 0;
    while i < N {
        let w = WORDS[(lcg(&mut s.rng) % 16) as usize];
        for &c in w { if i < N { s.input[i] = c; i += 1; } }
        if lcg(&mut s.rng) % 7 == 0 && i < N { s.input[i] = b'0' + (lcg(&mut s.rng) % 10) as u8; i += 1; }
    }
    s.output.clear();
    for h in s.head.iter_mut() { *h = u32::MAX; }
    s.pos = 0;
}

#[no_mangle]
pub extern "C" fn init(blocks: i64) {
    let mut s = S { input: vec![0; N], output: Vec::with_capacity(N + N / 8), head: vec![u32::MAX; 1 << HBITS],
                    pos: 0, rng: 42, blocks_left: blocks, block: 0 };
    fill(&mut s);
    unsafe { S_ = Some(s); }
}

#[no_mangle]
pub extern "C" fn step() -> i32 {
    let s = unsafe { (*core::ptr::addr_of_mut!(S_)).as_mut().unwrap() };
    if s.blocks_left == 0 { return 1; }
    let end = (s.pos + CHUNK).min(N);
    while s.pos < end {
        let p = s.pos;
        let mut best_len = 0; let mut best_off = 0;
        if p + 3 <= N {
            let h = ((u32::from_le_bytes([s.input[p], s.input[p + 1], s.input[p + 2], 0]).wrapping_mul(2654435761)) >> (32 - HBITS)) as usize;
            let cand = s.head[h];
            s.head[h] = p as u32;
            if cand != u32::MAX && p - cand as usize <= WINDOW {
                let c = cand as usize;
                let mut l = 0;
                while p + l < N && l < 255 && s.input[c + l] == s.input[p + l] { l += 1; }
                if l >= 4 { best_len = l; best_off = p - c; }
            }
        }
        if best_len > 0 {
            s.output.extend_from_slice(&[0xFF, best_len as u8, (best_off >> 8) as u8, best_off as u8]);
            s.pos += best_len;
        } else {
            s.output.push(s.input[p]);
            s.pos += 1;
        }
    }
    if s.pos >= N {
        let mut h: u64 = 1469598103934665603;
        for &b in &s.output { h = (h ^ b as u64).wrapping_mul(1099511628211); }
        unsafe { out((h ^ (s.output.len() as u64) << 40) as i64 & 0x7fff_ffff_ffff_ffff) }
        s.block += 1;
        s.blocks_left -= 1;
        fill(s);
    }
    0
}
