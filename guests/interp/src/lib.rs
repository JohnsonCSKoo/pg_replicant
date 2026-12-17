//! Low dirty-rate guest: the same stack-machine VM and Fibonacci program as the SQL POC,
//! one VM instruction per step(). State is a few hundred bytes.
#[link(wasm_import_module = "env")]
extern "C" { fn out(v: i64); }

const PUSH: u8 = 0; const LOAD: u8 = 1; const STORE: u8 = 2; const ADD: u8 = 3; const SUB: u8 = 4;
const MOD: u8 = 5; const JZ: u8 = 6; const JMP: u8 = 7; const OUT: u8 = 8; const HALT: u8 = 9;

struct Vm { code: [(u8, i64); 24], pc: usize, sp: usize, st: [i64; 16], rg: [i64; 8] }
static mut VM: Vm = Vm { code: [(0, 0); 24], pc: 0, sp: 0, st: [0; 16], rg: [0; 8] };

/// count = number of Fibonacci values to emit (17 instructions each)
#[no_mangle]
pub extern "C" fn init(count: i64) {
    let vm = unsafe { &mut *core::ptr::addr_of_mut!(VM) };
    vm.code = [(PUSH,0),(STORE,0),(PUSH,1),(STORE,1),(PUSH,count),(STORE,2),
               (LOAD,2),(JZ,23),(LOAD,0),(OUT,0),(LOAD,0),(LOAD,1),(ADD,0),(PUSH,1_000_000_007),(MOD,0),
               (LOAD,1),(STORE,0),(STORE,1),(LOAD,2),(PUSH,1),(SUB,0),(STORE,2),(JMP,6),(HALT,0)];
}

#[no_mangle]
pub extern "C" fn step() -> i32 {
    let vm = unsafe { &mut *core::ptr::addr_of_mut!(VM) };
    let (op, a) = vm.code[vm.pc];
    vm.pc += 1;
    match op {
        PUSH => { vm.st[vm.sp] = a; vm.sp += 1; }
        LOAD => { vm.st[vm.sp] = vm.rg[a as usize]; vm.sp += 1; }
        STORE => { vm.sp -= 1; vm.rg[a as usize] = vm.st[vm.sp]; }
        ADD => { vm.sp -= 1; vm.st[vm.sp - 1] += vm.st[vm.sp]; }
        SUB => { vm.sp -= 1; vm.st[vm.sp - 1] -= vm.st[vm.sp]; }
        MOD => { vm.sp -= 1; vm.st[vm.sp - 1] %= vm.st[vm.sp]; }
        JZ => { vm.sp -= 1; if vm.st[vm.sp] == 0 { vm.pc = a as usize; } }
        JMP => { vm.pc = a as usize; }
        OUT => { vm.sp -= 1; unsafe { out(vm.st[vm.sp]) } }
        _ => { vm.pc -= 1; return 1; }
    }
    0
}
