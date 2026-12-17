//! Standalone measurement of the open risk from the POC: how fast do real guests dirty memory
//! when run by a native (JIT) executor, compared with what logical replication can apply?
//! Also checks that checkpoint + restore at every quantum reproduces an uninterrupted run.
//!
//! usage: replicant-bench <guests-dir> [seconds-per-config]
use anyhow::Result;
use replicant_core::{engine, Program, PAGE};
use std::collections::BTreeMap;
use std::time::Instant;

struct Guest {
    name: &'static str,
    endless: Vec<i64>,
    finite: Vec<i64>,
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(1).cloned().unwrap_or_else(|| "guests/target/wasm32-unknown-unknown/release".into());
    let secs: f64 = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(2.0);
    let guests = [
        Guest { name: "interp", endless: vec![1_000_000_000_000_000], finite: vec![2000] },
        Guest { name: "compress", endless: vec![1_000_000_000], finite: vec![3] },
        Guest { name: "churn", endless: vec![1_000_000_000_000_000, 20_000], finite: vec![60_000, 20_000] },
    ];
    let eng = engine()?;

    println!("== determinism: checkpoint and restore into a fresh instance after every quantum ==");
    for g in &guests {
        let wasm = std::fs::read(format!("{dir}/{}.wasm", g.name))?;
        let prog = Program::new(&eng, &wasm)?;
        // uninterrupted
        let mut p = prog.spawn(&g.finite)?;
        let mut straight = Vec::new();
        while !p.halted {
            straight.extend(p.run(u64::MAX, u64::MAX, false)?.outputs);
        }
        // checkpointed: persist dirty pages + globals each quantum, rebuild from them each time
        let mut store: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut p = prog.spawn(&g.finite)?;
        let mut outs = Vec::new();
        let mut quanta = 0u64;
        loop {
            let q = p.run(100_000, u64::MAX, true)?;
            for &n in &q.dirty {
                store.insert(n, p.page(n).to_vec());
            }
            let globals = p.globals();
            outs.extend(q.outputs);
            quanta += 1;
            if q.halted {
                break;
            }
            p = prog.restore(q.mem_pages, store.iter().map(|(k, v)| (*k, v.as_slice())), &globals, false)?;
        }
        println!(
            "{:9} outputs {:6}  quanta {:6}  restored-run identical: {}",
            g.name,
            straight.len(),
            quanta,
            if outs == straight { "yes" } else { "NO" }
        );
        if g.name == "interp" {
            println!("          first values: {:?}", &straight[..10]);
        }
    }

    println!("\n== dirty-memory rate per quantum size ({secs} s each) ==");
    println!("guest,fuel_per_quantum,track_dirty,quanta,steps,winstr_per_s,steps_per_s,quanta_per_s,mem_kb,dirty_pages_per_quantum,dirty_kb_per_quantum,dirty_mb_per_s");
    let mut csv = String::from("guest,fuel_per_quantum,track_dirty,quanta,steps,winstr_per_s,steps_per_s,quanta_per_s,mem_kb,dirty_pages_per_quantum,dirty_kb_per_quantum,dirty_mb_per_s\n");
    for g in &guests {
        let wasm = std::fs::read(format!("{dir}/{}.wasm", g.name))?;
        let prog = Program::new(&eng, &wasm)?;
        for (fuel, track) in [(10_000_000u64, false), (10_000, true), (100_000, true), (1_000_000, true), (10_000_000, true)] {
            let mut p = prog.spawn(&g.endless)?;
            // warm up: let the heap reach steady state, and absorb the initial all-pages checkpoint
            let t = Instant::now();
            while t.elapsed().as_secs_f64() < 0.5 {
                p.run(1_000_000, u64::MAX, true)?;
            }
            let (mut quanta, mut steps, mut fuelsum, mut dirty) = (0u64, 0u64, 0u64, 0u64);
            let t = Instant::now();
            let mut mem = 0;
            while t.elapsed().as_secs_f64() < secs {
                let q = p.run(fuel, u64::MAX, track)?;
                quanta += 1;
                steps += q.steps;
                fuelsum += q.fuel;
                dirty += q.dirty.len() as u64;
                mem = q.mem_pages as usize * PAGE;
            }
            let el = t.elapsed().as_secs_f64();
            let line = format!(
                "{},{},{},{},{},{:.0},{:.0},{:.0},{},{:.1},{:.1},{:.1}",
                g.name, fuel, track, quanta, steps,
                fuelsum as f64 / el, steps as f64 / el, quanta as f64 / el,
                mem / 1024,
                dirty as f64 / quanta as f64,
                dirty as f64 * 4.0 / quanta as f64,
                dirty as f64 * PAGE as f64 / el / 1e6,
            );
            println!("{line}");
            csv.push_str(&line);
            csv.push('\n');
        }
    }
    std::fs::create_dir_all("results")?;
    std::fs::write("results/wasm_dirty.csv", csv)?;
    Ok(())
}
