//! High dirty-rate guest: allocation churn. Keeps a BTreeMap of up to `live` entries with
//! random-sized Vec<u8> values (16..1024 bytes). Each step() inserts one random entry, evicts
//! one when over capacity, and mutates a random existing value. Writes are scattered across a
//! heap of several MB. Emits a checksum every 4096 steps; halts after `steps` steps.
use std::collections::BTreeMap;
#[link(wasm_import_module = "env")]
extern "C" { fn out(v: i64); }

struct S { map: BTreeMap<u64, Vec<u8>>, rng: u64, n: u64, steps: u64, live: usize, sum: u64 }
static mut S_: Option<S> = None;
fn lcg(r: &mut u64) -> u64 { *r = r.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); *r >> 17 }

#[no_mangle]
pub extern "C" fn init(steps: i64, live: i64) {
    unsafe { S_ = Some(S { map: BTreeMap::new(), rng: 7, n: 0, steps: steps as u64, live: live as usize, sum: 0 }); }
}

#[no_mangle]
pub extern "C" fn step() -> i32 {
    let s = unsafe { (*core::ptr::addr_of_mut!(S_)).as_mut().unwrap() };
    if s.n >= s.steps { return 1; }
    let k = lcg(&mut s.rng) % (s.live as u64 * 4);
    let len = 16 + (lcg(&mut s.rng) % 1009) as usize;
    let fillb = (lcg(&mut s.rng) & 0xff) as u8;
    s.map.insert(k, vec![fillb; len]);
    if s.map.len() > s.live {
        let victim = lcg(&mut s.rng) % (s.live as u64 * 4);
        let key = s.map.range(victim..).next().map(|(k, _)| *k).or_else(|| s.map.keys().next().copied());
        if let Some(key) = key { s.map.remove(&key); }
    }
    let probe = lcg(&mut s.rng) % (s.live as u64 * 4);
    if let Some((_, v)) = s.map.range_mut(probe..).next() {
        let i = (lcg(&mut s.rng) as usize) % v.len();
        v[i] = v[i].wrapping_add(1);
        s.sum = s.sum.wrapping_mul(31).wrapping_add(v[i] as u64 + v.len() as u64);
    }
    s.n += 1;
    if s.n % 4096 == 0 { unsafe { out((s.sum ^ s.map.len() as u64) as i64 & 0x7fff_ffff_ffff_ffff) } }
    0
}
