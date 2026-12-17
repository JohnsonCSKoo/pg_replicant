//! Resumable Wasm processes with page-granular checkpoints.
//!
//! A guest exports `init(...)` and `step() -> i32` (0 = continue, 1 = halted) and imports
//! `env.out(i64)`. Between `step()` calls the guest's whole state is its linear memory plus its
//! exported mutable globals (`__stack_pointer`), so every step boundary is a checkpoint.
//!
//! A quantum runs `step()` until a fuel budget (fuel ~ Wasm instructions) is spent. Afterwards
//! the memory is diffed against a shadow copy in 4 KB pages, and only the dirty pages, the
//! globals and the outputs need persisting. `Proc::restore` rebuilds an identical process from
//! those pages on any node.
//!
//! Non-determinism enters only through host calls. `env.input() -> i64` returns the next value
//! from a queue the embedder fills before the quantum, or -1 if it is empty, in which case the
//! call blocks: the quantum ends after that step (`Quantum::blocked`) so an idle process costs
//! one logged syscall per quantum, not one per poll. Every value it returns is recorded in
//! `Quantum::sys`. Feeding that log back reproduces the run exactly,
//! which is what replay-based recovery relies on.

use anyhow::{anyhow, bail, Result};
use std::collections::VecDeque;
pub use wasmtime::Engine;
use wasmtime::{Config, Instance, Linker, Memory, Module, Store, TypedFunc, Val};

pub const PAGE: usize = 4096;

/// Fuel given to the store before each step; a single step that burns more than this traps.
const STEP_FUEL_CEILING: u64 = 1 << 40;

pub struct Program {
    engine: Engine,
    module: Module,
    linker: Linker<Host>,
    /// exported mutable globals, in a fixed order (their values form the "registers")
    globals: Vec<String>,
}

#[derive(Default)]
pub struct Host {
    pub out: Vec<i64>,
    /// values `env.input()` will return, in order
    pub inputs: VecDeque<i64>,
    /// how many values were taken from `inputs`
    pub taken: u64,
    /// every value `env.input()` returned (including -1 for "nothing"), in call order
    pub sys: Vec<i64>,
    /// `env.input()` found the queue empty during the current step
    pub blocked: bool,
}

pub struct Proc {
    store: Store<Host>,
    instance: Instance,
    memory: Memory,
    step: TypedFunc<(), i32>,
    shadow: Vec<u8>,
    globals: Vec<String>,
    pub halted: bool,
    /// end the quantum when `env.input()` blocks (off while replaying a log)
    pub stop_on_block: bool,
}

#[derive(Debug, Default)]
pub struct Quantum {
    pub steps: u64,
    pub fuel: u64,
    pub halted: bool,
    pub outputs: Vec<i64>,
    /// numbers of the 4 KB pages that changed during this quantum
    pub dirty: Vec<u32>,
    /// total memory size in 4 KB pages after the quantum
    pub mem_pages: u32,
    /// results of non-deterministic host calls, in order (the syscall log)
    pub sys: Vec<i64>,
    /// how many queued inputs were consumed
    pub inputs_taken: u64,
    /// the quantum ended early because `env.input()` blocked
    pub blocked: bool,
}



pub fn engine() -> Result<Engine> {
    let mut c = Config::new();
    c.consume_fuel(true);
    // No helper threads (the parallel-compilation feature is off): this runs inside a Postgres backend.
    Ok(Engine::new(&c)?)
}

impl Program {
    pub fn new(engine: &Engine, wasm: &[u8]) -> Result<Self> {
        let module = Module::new(engine, wasm).map_err(|e| anyhow!("compiling guest: {e}"))?;
        let mut linker = Linker::new(engine);
        linker.func_wrap("env", "out", |mut c: wasmtime::Caller<'_, Host>, v: i64| {
            c.data_mut().out.push(v);
        })?;
        linker.func_wrap("env", "input", |mut c: wasmtime::Caller<'_, Host>| -> i64 {
            let h = c.data_mut();
            let v = match h.inputs.pop_front() {
                Some(v) => {
                    h.taken += 1;
                    v
                }
                None => {
                    h.blocked = true;
                    -1
                }
            };
            h.sys.push(v);
            v
        })?;
        let mut globals: Vec<String> = module
            .exports()
            .filter(|e| matches!(e.ty(), wasmtime::ExternType::Global(g) if g.mutability() == wasmtime::Mutability::Var))
            .map(|e| e.name().to_string())
            .collect();
        globals.sort();
        for need in ["init", "step", "memory"] {
            if module.get_export(need).is_none() {
                bail!("guest does not export `{need}`");
            }
        }
        Ok(Program { engine: engine.clone(), module, linker, globals })
    }

    /// Whether the guest imports `env.input` (if not, there is no input queue to fetch).
    pub fn imports_input(&self) -> bool {
        self.module.imports().any(|i| i.module() == "env" && i.name() == "input")
    }

    fn instantiate(&self) -> Result<Proc> {
        let mut store = Store::new(&self.engine, Host::default());
        store.set_fuel(STEP_FUEL_CEILING)?;
        let instance = self.linker.instantiate(&mut store, &self.module)?;
        let memory = instance.get_memory(&mut store, "memory").ok_or_else(|| anyhow!("no memory"))?;
        let step = instance.get_typed_func::<(), i32>(&mut store, "step")?;
        Ok(Proc { store, instance, memory, step, shadow: Vec::new(), globals: self.globals.clone(), halted: false, stop_on_block: true })
    }

    /// Start a new process: instantiate and call `init(args...)`. The first checkpoint after
    /// this reports every non-zero page as dirty, since the shadow starts empty (all zeros).
    pub fn spawn(&self, args: &[i64]) -> Result<Proc> {
        let mut p = self.instantiate()?;
        let init = p.instance.get_func(&mut p.store, "init").unwrap();
        let params: Vec<Val> = args.iter().map(|a| Val::I64(*a)).collect();
        init.call(&mut p.store, &params, &mut []).map_err(|e| anyhow!("guest init: {e}"))?;
        p.store.data_mut().out.clear();
        Ok(p)
    }

    /// Rebuild a process from persisted state: memory size, the pages that are non-zero, and
    /// the globals blob. Pages not supplied are zero.
    pub fn restore<'a>(
        &self,
        mem_pages: u32,
        pages: impl IntoIterator<Item = (u32, &'a [u8])>,
        globals: &[u8],
        halted: bool,
    ) -> Result<Proc> {
        let mut p = self.instantiate()?;
        let want = mem_pages as usize * PAGE;
        let have = p.memory.data_size(&p.store);
        if want > have {
            p.memory.grow(&mut p.store, ((want - have) / 65536) as u64)?;
        }
        let mem = p.memory.data_mut(&mut p.store);
        if mem.len() != want {
            bail!("memory size mismatch after grow: {} vs {}", mem.len(), want);
        }
        mem.fill(0);
        for (n, data) in pages {
            let off = n as usize * PAGE;
            mem[off..off + data.len()].copy_from_slice(data);
        }
        p.shadow = mem.to_vec();
        p.set_globals(globals)?;
        p.halted = halted;
        Ok(p)
    }
}

impl Proc {
    /// Queue values for `env.input()` during the next `run`. Unused ones are dropped after it.
    pub fn feed(&mut self, values: impl IntoIterator<Item = i64>) {
        self.store.data_mut().inputs.extend(values);
    }

    /// Run `step()` until `fuel_budget` is spent, `max_steps` reached, or the guest halts.
    /// Never interrupts a step, so the state afterwards is always resumable.
    pub fn run(&mut self, fuel_budget: u64, max_steps: u64, track_dirty: bool) -> Result<Quantum> {
        let mut q = Quantum::default();
        if self.halted {
            q.halted = true;
            q.mem_pages = (self.memory.data_size(&self.store) / PAGE) as u32;
            return Ok(q);
        }
        self.store.set_fuel(STEP_FUEL_CEILING)?;
        while q.fuel < fuel_budget && q.steps < max_steps {
            let r = self.step.call(&mut self.store, ())?;
            q.steps += 1;
            q.fuel = STEP_FUEL_CEILING - self.store.get_fuel()?;
            if r != 0 {
                self.halted = true;
                break;
            }
            if std::mem::take(&mut self.store.data_mut().blocked) && self.stop_on_block {
                q.blocked = true;
                break;
            }
        }
        q.halted = self.halted;
        let h = self.store.data_mut();
        q.outputs = std::mem::take(&mut h.out);
        q.sys = std::mem::take(&mut h.sys);
        q.inputs_taken = std::mem::take(&mut h.taken);
        h.inputs.clear();
        let mem = self.memory.data(&self.store);
        q.mem_pages = (mem.len() / PAGE) as u32;
        if track_dirty {
            q.dirty = diff_pages(&mut self.shadow, mem);
        }
        Ok(q)
    }

    /// Pages changed since the last diff (or since restore/spawn); updates the shadow copy.
    pub fn diff(&mut self) -> Vec<u32> {
        let mem = self.memory.data(&self.store);
        diff_pages(&mut self.shadow, mem)
    }

    pub fn page(&self, n: u32) -> &[u8] {
        let off = n as usize * PAGE;
        &self.memory.data(&self.store)[off..off + PAGE]
    }

    pub fn mem_bytes(&self) -> usize {
        self.memory.data_size(&self.store)
    }

    /// Exported mutable globals, little-endian i64 each, in sorted-name order.
    pub fn globals(&mut self) -> Vec<u8> {
        let mut b = Vec::with_capacity(self.globals.len() * 8);
        for name in &self.globals {
            let g = self.instance.get_global(&mut self.store, name).unwrap();
            let v = match g.get(&mut self.store) {
                Val::I32(x) => x as i64,
                Val::I64(x) => x,
                other => panic!("unsupported global type {other:?}"),
            };
            b.extend_from_slice(&v.to_le_bytes());
        }
        b
    }

    fn set_globals(&mut self, b: &[u8]) -> Result<()> {
        if b.len() != self.globals.len() * 8 {
            bail!("globals blob has {} bytes, expected {}", b.len(), self.globals.len() * 8);
        }
        for (i, name) in self.globals.clone().iter().enumerate() {
            let v = i64::from_le_bytes(b[i * 8..i * 8 + 8].try_into().unwrap());
            let g = self.instance.get_global(&mut self.store, name).unwrap();
            let val = match g.ty(&self.store).content() {
                wasmtime::ValType::I32 => Val::I32(v as i32),
                _ => Val::I64(v),
            };
            g.set(&mut self.store, val)?;
        }
        Ok(())
    }
}

/// Compare memory with the shadow copy page by page; update the shadow and return the numbers
/// of pages that changed. Pages beyond the shadow's length (memory grew) count as changed if
/// they are non-zero.
/// Pages of `mem` that differ from `shadow`; copies them into `shadow`. Cost is O(memory size).
pub fn diff_pages(shadow: &mut Vec<u8>, mem: &[u8]) -> Vec<u32> {
    let old_len = shadow.len();
    if mem.len() > old_len {
        shadow.resize(mem.len(), 0);
    }
    let mut dirty = Vec::new();
    for (n, (s, m)) in shadow.chunks_mut(PAGE).zip(mem.chunks(PAGE)).enumerate() {
        if s != m {
            s.copy_from_slice(m);
            dirty.push(n as u32);
        }
    }
    dirty
}
