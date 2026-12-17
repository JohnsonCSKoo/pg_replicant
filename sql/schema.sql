-- Toy machine whose entire process state lives in rows. Applied identically on A and B.
--
-- vm_program : code (immutable once loaded)
-- vm_proc    : one row = one process: pc, operand stack, registers, status, owner node,
--              step counter, output sequence, optional "memory" blob (used to scale state size)
-- vm_page    : alternative representation of memory as 4 KB page rows (only dirty pages written)
-- vm_output  : the process's output log, one row per OUT instruction
-- vm_node    : which node this instance is (A or B). Local, never replicated.
--
-- A "syscall"/scheduling quantum is one transaction: lock the proc row, run up to N
-- instructions, write the new state and any output rows, commit. State and output commit
-- atomically, which is what makes resume-after-takeover exactly-once.

create table vm_program (
  prog_id int primary key,
  name    text not null,
  ops     text[] not null,
  args    bigint[] not null
);

create table vm_proc (
  pid      int primary key,
  ppid     int,
  prog_id  int not null,
  owner    text not null,              -- node allowed to execute this process (the fence)
  status   text not null,              -- running | halted
  pc       int not null default 0,
  stack    bigint[] not null default '{}',
  regs     bigint[] not null default '{0,0,0,0,0,0,0,0}',
  steps    bigint not null default 0,  -- instructions retired so far
  out_seq  int not null default 0,
  mem      bytea,                      -- whole-blob memory (state-size experiments)
  ts       timestamptz                 -- clock_timestamp() of the last write (lag probe)
);

create table vm_page (
  pid    int not null,
  pageno int not null,
  data   bytea not null,
  primary key (pid, pageno)
);

create table vm_output (
  pid  int not null,
  seq  int not null,
  step bigint not null,
  val  bigint not null,
  primary key (pid, seq)
);

create table vm_node (name text not null);

-- Benchmark bookkeeping, local to each node (not published).
create table bench_run (
  run_id     serial primary key,
  label      text,
  pid        int,
  batch      int,
  sync       text,
  mode       text,
  mem_bytes  int,
  ident      text,
  steps      bigint,
  commits    bigint,
  secs       float8,
  wal_bytes  bigint
);

-- Execute up to p_n instructions of process p_pid on node p_node, in the caller's transaction.
-- p_mode controls memory traffic per quantum:
--   'none'  : no memory
--   'clean' : memory exists but is not written
--   'dirty' : one byte of the whole-blob mem column is written per quantum
--   'paged' : one byte of one 4 KB vm_page row is written per quantum
-- Returns instructions executed (0 if this node does not own a running process with that pid).
create or replace function vm_exec(p_pid int, p_n int, p_node text, p_mode text default 'none')
returns int language plpgsql as $$
declare
  r    vm_proc;
  ops  text[];
  args bigint[];
  v_pc int;
  st   bigint[];
  sp   int;
  rg   bigint[];
  seq  int;
  i    int := 0;
  op   text;
  a    bigint;
  stat text := 'running';
  npages int;
begin
  -- The fence: only the owner may step a running process. A concurrent ownership change
  -- takes the row lock first; after we wait for it, the WHERE is rechecked and we get nothing.
  select * into r from vm_proc
   where pid = p_pid and owner = p_node and status = 'running'
   for update;
  if not found then return 0; end if;

  select p.ops, p.args into ops, args from vm_program p where p.prog_id = r.prog_id;
  v_pc := r.pc; st := r.stack; sp := coalesce(array_length(st, 1), 0);
  rg := r.regs; seq := r.out_seq;

  while i < p_n loop
    op := ops[v_pc + 1]; a := args[v_pc + 1];
    v_pc := v_pc + 1; i := i + 1;
    case op
      when 'PUSH'  then sp := sp + 1; st[sp] := a;
      when 'LOAD'  then sp := sp + 1; st[sp] := rg[a + 1];
      when 'STORE' then rg[a + 1] := st[sp]; sp := sp - 1;
      when 'ADD'   then st[sp - 1] := st[sp - 1] + st[sp]; sp := sp - 1;
      when 'SUB'   then st[sp - 1] := st[sp - 1] - st[sp]; sp := sp - 1;
      when 'MOD'   then st[sp - 1] := st[sp - 1] % st[sp]; sp := sp - 1;
      when 'JZ'    then if st[sp] = 0 then v_pc := a; end if; sp := sp - 1;
      when 'JMP'   then v_pc := a;
      when 'OUT'   then
        seq := seq + 1;
        insert into vm_output(pid, seq, step, val) values (p_pid, seq, r.steps + i, st[sp]);
        sp := sp - 1;
      when 'HALT'  then v_pc := v_pc - 1; stat := 'halted'; exit;
      else raise exception 'bad opcode % at pc %', op, v_pc - 1;
    end case;
  end loop;

  update vm_proc set
    pc = v_pc,
    stack = st[1:sp],
    regs = rg,
    steps = r.steps + i,
    out_seq = seq,
    status = stat,
    mem = case when p_mode = 'dirty'
               then set_byte(r.mem, ((r.steps + i) % length(r.mem))::int, ((r.steps + i) % 256)::int)
               else r.mem end,
    ts = clock_timestamp()
  where vm_proc.pid = p_pid;

  if p_mode = 'paged' then
    select count(*) into npages from vm_page where vm_page.pid = p_pid;
    update vm_page set data = set_byte(data, ((r.steps + i) % 4096)::int, ((r.steps + i) % 256)::int)
     where vm_page.pid = p_pid and pageno = ((r.steps + i) / p_n) % npages;
  end if;
  return i;
end $$;

-- Scheduler loop: one transaction per quantum of p_batch instructions, committing between
-- quanta. Stops at halt, after p_max_steps, after p_secs seconds, or when it loses ownership.
-- Records one row in bench_run.
create or replace procedure vm_run(
  p_pid int, p_batch int, p_max_steps bigint default 9223372036854775807,
  p_secs float8 default 1e9, p_mode text default 'none', p_label text default null)
language plpgsql as $$
declare
  node text := (select name from vm_node);
  t0 timestamptz := clock_timestamp();
  lsn0 pg_lsn := pg_current_wal_insert_lsn();
  done bigint := 0;
  ncommit bigint := 0;
  k int;
  secs float8;
begin
  commit;  -- start the measured region with a fresh transaction
  loop
    k := vm_exec(p_pid, least(p_batch::bigint, p_max_steps - done)::int, node, p_mode);
    commit;
    exit when k = 0;
    done := done + k;
    ncommit := ncommit + 1;
    exit when done >= p_max_steps;
    exit when extract(epoch from clock_timestamp() - t0) >= p_secs;
  end loop;
  secs := extract(epoch from clock_timestamp() - t0);
  insert into bench_run(label, pid, batch, sync, mode, mem_bytes, ident, steps, commits, secs, wal_bytes)
  select p_label, p_pid, p_batch, current_setting('synchronous_commit'), p_mode,
         coalesce(length(mem), 0) + coalesce((select sum(length(data)) from vm_page g where g.pid = p_pid), 0),
         (select case relreplident when 'd' then 'default' when 'f' then 'full' else relreplident::text end
            from pg_class where oid = 'vm_proc'::regclass),
         done, ncommit, secs, pg_current_wal_insert_lsn() - lsn0
    from vm_proc where pid = p_pid;
  commit;
end $$;

-- The test program: iterative Fibonacci mod 1e9+7, emitting fib(0..count-1).
-- regs: r0 = a, r1 = b, r2 = remaining count. 17 instructions per loop iteration.
create or replace function vm_load_fib(p_prog_id int, p_count bigint) returns void
language sql as $$
  insert into vm_program(prog_id, name, ops, args) values (p_prog_id, 'fib(' || p_count || ')',
    array['PUSH','STORE','PUSH','STORE','PUSH','STORE',      -- 0..5   a=0 b=1 n=count
          'LOAD','JZ',                                      -- 6..7   if n==0 goto 23
          'LOAD','OUT',                                     -- 8..9   out a
          'LOAD','LOAD','ADD','PUSH','MOD',                 -- 10..14 (a+b) mod p
          'LOAD','STORE','STORE',                           -- 15..17 a=b, b=(a+b)
          'LOAD','PUSH','SUB','STORE','JMP',                -- 18..22 n=n-1, goto 6
          'HALT'],                                          -- 23
    array[0,0, 1,1, p_count,2,
          2,23,
          0,0,
          0,1,0,1000000007,0,
          1,0,1,
          2,1,0,2,6,
          0]);
$$;

-- Spawn a process. p_mem_bytes > 0 allocates random (incompressible) memory, either as one
-- blob in vm_proc.mem or, when p_paged, as 4 KB vm_page rows.
create or replace function vm_spawn(p_pid int, p_prog_id int, p_owner text,
                                    p_mem_bytes int default 0, p_paged boolean default false)
returns void language plpgsql as $$
declare blob bytea;
begin
  if p_mem_bytes > 0 then
    select string_agg(decode(md5(random()::text || g::text), 'hex'), ''::bytea)
      into blob from generate_series(1, greatest(1, p_mem_bytes / 16)) g;
    blob := substring(blob from 1 for p_mem_bytes);
  end if;
  insert into vm_proc(pid, prog_id, owner, status, mem)
  values (p_pid, p_prog_id, p_owner, 'running', case when p_paged then null else blob end);
  if p_paged and p_mem_bytes > 0 then
    -- pages are always a full 4 KB, so memory smaller than a page still costs one page
    while length(blob) < 4096 loop blob := blob || blob; end loop;
    insert into vm_page(pid, pageno, data)
    select p_pid, g, substring(blob from g * 4096 + 1 for 4096)
      from generate_series(0, greatest(1, p_mem_bytes / 4096) - 1) g;
  end if;
end $$;
