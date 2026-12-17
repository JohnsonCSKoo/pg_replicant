// Baseline: the identical stack machine and fib program as plain in-memory JavaScript.
// Usage: node baseline/vm.js <count> [print]
//   count: fib values to emit (17 instructions per value, plus 7 setup/exit)
//   print: print the output values comma-separated (for correctness comparison)
const count = BigInt(process.argv[2] || '1000000');
const ops = ['PUSH','STORE','PUSH','STORE','PUSH','STORE','LOAD','JZ','LOAD','OUT',
             'LOAD','LOAD','ADD','PUSH','MOD','LOAD','STORE','STORE','LOAD','PUSH','SUB','STORE','JMP','HALT'];
const args = [0n,0n,1n,1n,count,2n,2n,23n,0n,0n,0n,1n,0n,1000000007n,0n,1n,0n,1n,2n,1n,0n,2n,6n,0n];
// Opcodes pre-decoded to ints, stack as a typed array of BigInt: a fair "fast interpreter".
const code = ops.map(o => ['PUSH','LOAD','STORE','ADD','SUB','MOD','JZ','JMP','OUT','HALT'].indexOf(o));
const st = new BigInt64Array(64), rg = new BigInt64Array(8);
let pc = 0, sp = 0, steps = 0; const out = [];
const t0 = process.hrtime.bigint();
for (;;) {
  const op = code[pc], a = args[pc]; pc++; steps++;
  switch (op) {
    case 0: st[sp++] = a; break;
    case 1: st[sp++] = rg[Number(a)]; break;
    case 2: rg[Number(a)] = st[--sp]; break;
    case 3: sp--; st[sp-1] += st[sp]; break;
    case 4: sp--; st[sp-1] -= st[sp]; break;
    case 5: sp--; st[sp-1] %= st[sp]; break;
    case 6: if (st[--sp] === 0n) pc = Number(a); break;
    case 7: pc = Number(a); break;
    case 8: out.push(st[--sp]); break;
    case 9: pc--; break;
  }
  if (op === 9) break;
}
const secs = Number(process.hrtime.bigint() - t0) / 1e9;
if (process.argv[3] === 'print') console.log(out.join(','));
else console.log(JSON.stringify({ steps, secs, steps_per_sec: Math.round(steps / secs), last: String(out[out.length - 1]) }));
