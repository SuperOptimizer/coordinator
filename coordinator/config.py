"""The site's configuration: a TOML file outside the repository ($COORD_CONFIG, else ~/.config/coordinator/config.toml).
Everything site-specific lives there - paths, pools, caps, repositories, secret files - never in this repository.
See config.example.toml for every key."""
import os, tomllib

DEFAULTS = {
    "state_dir": "~/.local/state/coordinator",
    "tick": 5,
    # kinds of job: their priority (lower first), the spend purpose their rentals count against, the traffic profile
    "kinds": {
        "gate": {"prio": 0, "purpose": "gate", "profile": "gate"},
        "train": {"prio": 1, "purpose": "train", "profile": "heavy"},
        "service": {"prio": 2, "purpose": "general", "profile": "light"},
        "perf": {"prio": 3, "purpose": "perf", "profile": "bench"},
        "tune": {"prio": 4, "purpose": "perf", "profile": "bench"},
        "cpu": {"prio": 5, "purpose": "general", "profile": "light"},
    },
    "local": {},     # NAME = {gpu = N | absent for a CPU slot, kinds = [...], lock = PATH, type = "..."}
    "vast": {
        "enabled": False, "key_file": "", "label_prefix": "cq-", "image": "", "disk_gb": 100,
        "max_instances": 3, "max_renting": 2, "reuse_min_free_gb": 5, "reuse_free_frac": 0.5, "keep_root": [], "idle_destroy": 1200, "deploy_wait": 480, "blacklist_days": 1.0,
        "filters": {"verified": True, "reliability": 0.95, "net_usd_per_tb": 3.0, "storage_usd_gb_month": 0.30,
                    "gpu_gb": 15.5, "cpus": 8, "ram_gb": 30, "cuda": 12.8, "compute_cap": [], "gpu_names": [],
                    "min_down_mbps_for_big": 200, "pcie_bw_min": 0, "ram_cgroup_frac": 0.95},
        # (GPU choice: a job naming no GPU (-g/--gpu) gets default_gpus, cheapest first, while its memory (-M/--mem) fits
        # cheap_gb; above that any GPU the filters allow; --target (timing that decides a setup) gets target_gpus)
        "default_gpus": [], "cheap_gb": 16, "target_gpus": [],
        "bid_margin": 1.15, "interruptible": True,
        "caps": {"total": 2.50},          # $/h per purpose, and the total
        "budget": {},                     # phase = NAME, NAME = {dollars = D, start_credit = C}
        "profiles": {"light": [0.0, 0.0, 1.0], "gate": [3.0, 1.0, 0.5], "bench": [0.5, 0.1, 0.5], "heavy": [48.0, 4.0, 8.0]},
        "ssh_key": "~/.ssh/id_ed25519",
    },
    "repos": {},     # NAME = {url, setup, pre, post}: shell run on the instance in the checkout (see the example)
    "secrets": {},   # NAME = {file, dest, format = "raw" | "bearer-header"}
    "web": {"port": 8765},
    "cache": {"dir": "", "repo": "", "token_file": ""},   # coord cache: local dir, private HF repo, the token's file
    "eff": {"gate_logs": "", "pod_prefix": ""},   # coord eff: the gates' time.log glob, their pods' instance label prefix
    "runs": {"feeds": []},   # globs of JSON-lines run feeds the daemon ingests (runs.py)
}

def _merge(a, b):
    for k, v in b.items():
        if isinstance(v, dict) and isinstance(a.get(k), dict): _merge(a[k], v)
        else: a[k] = v
    return a

def load():
    import copy
    c = copy.deepcopy(DEFAULTS)
    p = os.path.expanduser(os.environ.get("COORD_CONFIG", "~/.config/coordinator/config.toml"))
    if os.path.exists(p):
        with open(p, "rb") as f: _merge(c, tomllib.load(f))
    c["state_dir"] = os.path.expanduser(os.environ.get("COORD_STATE", c["state_dir"]))
    if os.environ.get("COORD_TEST") == "1":   # (tests/lib.sh: a test's state is a throwaway one, never a live site's)
        import tempfile
        sd, tmp = os.path.realpath(c["state_dir"]), os.path.realpath(tempfile.gettempdir())
        if not sd.startswith(tmp + os.sep): raise SystemExit(f"coord test: refused: state dir {sd} is not under {tmp}")
    c["_path"] = p
    return c
