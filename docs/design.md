# coordinator: design

Agents and people lose hours waiting on machines and coordinating them by hand. Each tool used to pick its own GPU:
lock scripts, a gate queue, rental scripts. The coordinator puts every job in one queue, behind one scheduler. You
submit and keep working, then pick up results asynchronously. Every job records where and how it ran.

## Shape
- **State:** SQLite (WAL) in `state_dir/q.db`. Every writer takes `BEGIN IMMEDIATE`; there are no other locks.
  - `jobs`: the spec, state, placement and the record.
  - `hosts`: local slots and rented instances, with state, type, rate, the builds present, fails and preemptions.
  - `events`: append-only.
  - `notes`: each agent's latest status line.
- **Scheduler (`coord daemon`):** one per site, under systemd with `KillMode=process`, so a restart leaves running jobs
  alone. Every `tick` seconds it:
  1. reaps finished runners and lost hosts;
  2. places queued jobs;
  3. rents for jobs that no host took;
  4. destroys idle or failing instances.

  It keeps no state in memory that the database lacks. After a restart it re-adopts running jobs by their runner's
  recorded pid plus that process's start time (a reused pid does not match), and by their exit files.
- **Runner:** each placed job gets one `sh` script (`jobs/ID/run.sh`) in a session of its own; its pid, the group's,
  is recorded.
  - On a local slot it takes the slot's flock (the one other tools on the machine share) and sets
    `CUDA_VISIBLE_DEVICES`.
  - On an instance it drives everything over ssh: fetch the repository at the job's sha, set up once per sha, run the
    pre hook, run the command (or each A/B arm in turn), fetch the files back, run the post hook.
  - It writes `jobs/ID/{log,exit}` and the fetched files under `out/`.
  - Cancel sends TERM to that recorded group only.
- **CLI (`coord`):** opens the database directly on the scheduler's machine. From elsewhere use
  `ssh HOST coord ...`; `--json -` passes a spec on stdin.

## Job spec
Built from the options (`coord submit -h`) or given as JSON with `--json`:
```
{"cmd": [...], "arms": [[...], [...]], "kind": "perf", "owner": "agent-7", "where": "any|local|vast",
 "repo": "NAME", "sha": "...", "vars": {"MCC": "abc1234"}, "env": {...},
 "gpu": ["RTX 5090"], "ngpu": 1, "vram": 24, "maxtime": 1800,
 "files": {"ab.sh": "..."}, "fetch": ["build/out.txt"], "secrets": ["hf"],
 "dedupe": "KEY", "after": [12]}
```
- `kind` sets the priority class and the spend purpose (config `[kinds]`).
- `dedupe` returns the existing job's id when one with that key is queued, running, or finished within the last day.
- `after` waits for those jobs; if one of them fails, this job fails too.
- Inputs never come from the scheduler's machine. A job fetches its data itself (HF, S3, HTTP); the only things sent
  are `files` (64 KB each, scripts) and `secrets`.

## Placement
- **Order:** priority class, then fair share (the owner with the fewest running jobs first), then age. A job requeued
  after a lost host goes to the head of the queue.
- **Local slots** take only the kinds they list, in the listed order of preference. This is how reservations are
  expressed (e.g. one GPU only for `train`).
- **Instances:**
  1. an idle one that already has the job's build (repo@sha);
  2. then the cheapest idle one that fits (GPU names, count, VRAM);
  3. else a rental, if fewer than `max_instances` exist and fewer than `max_renting` are renting.

  Rentals score offers by the job's cost on each host: rate × (hours + download time at the host's speed) + GB in and
  out at the host's prices (`[vast.profiles]` per kind). They are interruptible first and filtered by reliability,
  bandwidth price, storage price, CPU, RAM and compute capability.
- **Spend:** a rental starts only if its purpose's live $/h plus the last 5 minutes' approvals stays under the
  purpose's cap. The account's total, counting every instance including other tools', must stay under the total cap.
  The budget phase must have room: warnings at 50/75/90 %, and at 100 % only gates may rent.
- **Lost hosts:** a preempted or vanished instance requeues its job (twice at most) and is destroyed. A host with 3
  failures is destroyed. A machine that doesn't come up within `deploy_wait` is left out for a day.
- **Strays:** an instance with our label that the database doesn't know is destroyed after 15 minutes.

## Host health
A GPU is not handed out when its NVIDIA stack is in trouble: after a run of Xid errors a card can stop completing work, and the
next CUDA start then spins in UVM holding the lock every other CUDA process waits on. `coordinator/preflight.sh` refuses a GPU
when the kernel log has an NVRM Xid line for it or any hung-task report in the last 30 minutes, a D-state process has an NVIDIA
device open, or nvidia-smi does not answer. It runs every 60 s for each local GPU slot (results and per-GPU Xid counts in
STATE/health.json) and in every runner before the job, on the host the job got. Refused: the job goes back to the queue; a
local slot goes `unhealthy` until `coord heal SLOT` (after a GPU reset) or a reboot; an instance is destroyed and its machine
blacklisted. The dashboard alerts on both.

## Verification
- **Record:** every finished job writes `record.json` (also stored in the database):
  - repo, sha, vars, and env (secret-looking names redacted);
  - host, GPU, machine, driver;
  - rc, wall time, cost;
  - the sha256 of each fetched output.
- **Notifications:** `done/OWNER/ID` holds "state rc outdir" for agents polling between tasks; `coord wait` blocks.

## Dashboard (`coord web`)
- Serves 127.0.0.1 only; reach it through an ssh tunnel.
- One static page polls `/api/state` every 4 s. It is read-only, with no actions.
- Panels:
  - jobs (state, wait, run time, ETA from maxtime, cost);
  - machines (GPU utilisation and memory from nvidia-smi locally and over ssh on instances, $/h, up, idle,
    preemptions);
  - money (credit, burn, per-purpose rate against caps, budget);
  - agents' notes and recent events;
  - run feeds;
  - command panels (config `[web.panels]`, e.g. a merge queue's listing).
- Secret-looking strings are redacted from panels.

The wider view (coordinator/insight.py, polled in the web process): an alerts bar (unhealthy GPUs and Xid counts, D-state
processes holding an NVIDIA device, a GPU at 0% holding memory, idle or stopped instances, spend over a cap, quiet agents,
stalled gate jobs, and the site's alert commands); countdowns, milestones and the best checkpoint; host health (CPU, RAM per
cgroup, disks, GPU temperature, power and clocks); spend over time (sampled every 5 min into the `spend` table; cumulative per
purpose, budget gauges, a projection); gate history with agreement against another queue's verdicts; landings per repo with a
lock file's hash; tracked runs' throughput; the cheapest vast offers per shape; and typed site panels (table, series, kv).

## Run feeds
A training or evaluation run appends JSON lines to a file the config's `[web] runs` globs match:
```
{"t": 1765495200.1, "run": "NAME", "kind": "train", "host": "...", "event": "start|step|ckpt|probe|end|error",
 "step": 1200, "of": 30000, "loss": {"total": 3.2, ...}, "sps": 0.43, "lr": 1e-5, "ckpt": "URL",
 "scores": {...}, "gpu_s": 5100, "vram_gb": 14.2, "coord": "JOBID", "msg": "..."}
```
- `t`, `run`, `kind` and `event` are always present; the other fields appear when they apply.
- The page shows each run's last line, a loss sparkline, its last checkpoint and its last probe scores.

## Safety
- The API key and secret files are read from paths in the config and never printed.
- Secrets reach an instance only over ssh's stdin into a mode-600 file, which is deleted when the runner ends, however
  it ends.
- Cancel and kill touch only recorded process groups.
- This repository is public. Site specifics stay in the gitignored config, and the hooks reject commits that hold
  secrets or match the site's patterns.

## Next
- Shared GPUs: pack non-timing jobs by VRAM.
- `lease`: hand a host to a client that drives it itself (a merge queue's gate).
- `verify: N`: rerun on other hosts and compare output hashes.
- Host blacklisting by failure rate across jobs.
- RunPod as a second rental pool.
