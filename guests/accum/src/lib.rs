//! Input-driven guest: reads values with env.input() (a non-deterministic "syscall": what it
//! returns depends on when clients inserted rows) and emits the running sum after each one.
//! Halts when it reads 0. Idle steps (no input yet) do nothing.
#[link(wasm_import_module = "env")]
extern "C" { fn out(v: i64); fn input() -> i64; }

static mut SUM: i64 = 0;
static mut COUNT: i64 = 0;

#[no_mangle]
pub extern "C" fn init() {}

#[no_mangle]
pub extern "C" fn step() -> i32 {
    let v = unsafe { input() };
    if v < 0 { return 0; }
    if v == 0 { return 1; }
    unsafe {
        SUM = SUM.wrapping_mul(31).wrapping_add(v);
        COUNT += 1;
        out(SUM ^ (COUNT << 48));
    }
    0
}
