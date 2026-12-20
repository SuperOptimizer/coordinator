"""The vast.ai pool: search offers by the job's cost on each host, rent (interruptible first), wait for ssh, destroy,
and keep the spend within the per-purpose caps and the budget. The API key is read from the configured file and never
printed. Instance state: STATE/vast/NAME/{ssh,create.json}."""
import json, os, sys, time, urllib.request, urllib.error

API = "https://console.vast.ai/api/v0/"

def cold_s(cores):   # (a cold winding compile's seconds against the host's cores: a950's measurements, interpolated)
    pts = [(4, 25.7), (12, 16.5), (32, 13.9)]
    c = max(1.0, float(cores))
    if c <= 4: return 25.7 * 4 / c if c < 4 else 25.7
    for (a, ta), (b, tb) in zip(pts, pts[1:]):
        if c <= b: return ta + (tb - ta) * (c - a) / (b - a)
    return 13.9

def ram_need(f, ram):
    """the offer RAM (GB) a job's -R GB needs: the container's memory limit is under the offer's cpu_ram (a PRO 6000 offer of
    123 GB gave a 118 GB cgroup), so -R is divided by [vast.filters] ram_cgroup_frac (0.95)"""
    r = float(ram or 0)
    return r / float(f.get("ram_cgroup_frac") or 1) if r > 0 else 0.0

class Vast:
    def __init__(self, cfg):
        self.c = cfg["vast"]; self.cfg = cfg
        self.dir = os.path.join(cfg["state_dir"], "vast"); os.makedirs(self.dir, exist_ok=True)
        self._key = None

    def key(self):
        if self._key is None:
            with open(os.path.expanduser(self.c["key_file"])) as f: self._key = f.read().strip()
        return self._key

    def call(self, method, path, body=None):
        req = urllib.request.Request(API + path, data=None if body is None else json.dumps(body).encode(), method=method,
                                     headers={"Authorization": "Bearer " + self.key(), "Content-Type": "application/json"})
        for t in range(4):
            try:
                with urllib.request.urlopen(req, timeout=60) as r: return json.load(r)
            except urllib.error.HTTPError as e:
                msg = e.read().decode(errors="replace")[:300]
                if e.code in (429, 500, 502, 503, 504) and t < 3: time.sleep(5 * (t + 1)); continue
                raise RuntimeError(f"vast: {method} {path.split('?')[0]}: HTTP {e.code}: {msg}")
            except (urllib.error.URLError, TimeoutError) as e:
                if t < 3: time.sleep(5 * (t + 1)); continue
                raise RuntimeError(f"vast: {method} {path.split('?')[0]}: {e}")

    # ---- offers
    def search(self, want, bid=True, n=400):
        """want: {"gpu": [names], "ngpu": N, "vram": GB, "profile": NAME}. Offers passing the filters, by job cost."""
        f = self.c["filters"]; d = float(want.get("disk") or self.c["disk_gb"])   # (--disk GB, else [vast] disk_gb)
        q = {"rentable": {"eq": True}, "rented": {"eq": False}, "num_gpus": {"eq": int(want.get("ngpu") or 1)},
             "reliability2": {"gte": f["reliability"]},
             "inet_down_cost": {"lte": f["net_usd_per_tb"] / 1000}, "inet_up_cost": {"lte": f["net_usd_per_tb"] / 1000},
             "gpu_ram": {"gte": max(f["gpu_gb"] * 1024, float(want.get("vram") or 0) * 1024 * 0.97)},   # (daemon.vram_ok: one test)
             "cpu_cores_effective": {"gte": f["cpus"]}, "cpu_ram": {"gte": max(f["ram_gb"], ram_need(f, want.get("ram"))) * 1024},
             "disk_space": {"gte": d}, "cuda_max_good": {"gte": f["cuda"]}, "type": "bid" if bid else "on-demand",
             "order": [["dph_total", "asc"]], "limit": n}
        if f["verified"]: q["verified"] = {"eq": True}
        # (host-to-GPU link, GB/s: [vast.filters] pcie_bw_min, or the job's --pcie when higher - a job whose offloads to host
        # memory are synchronous pays a slow link every step: PCIe 5 x16 offers read 52-55, the slow half 24-28 at one price)
        pb = max(float(f.get("pcie_bw_min") or 0), float(want.get("pcie_bw") or 0))
        if pb > 0: q["pcie_bw"] = {"gte": pb}
        # (--down Mb/s: the offer's advertised download at least that - a job fetching 40+ GB; the measured one is checked at rent)
        if float(want.get("down_mbps") or 0) > 0: q["inet_down"] = {"gte": float(want["down_mbps"])}
        if f["compute_cap"]: q["compute_cap"] = {"in": f["compute_cap"]}
        names = want.get("gpu") or f["gpu_names"]
        # ([vast] paused_gpus: GPU names not rented at all - a class under investigation; a -g of only those finds no offer)
        # ([vast] paused_bid_gpus: those not rented interruptible - on-demand still)
        pz = set(self.c.get("paused_gpus") or []) | (set(self.c.get("paused_bid_gpus") or []) if bid else set())
        if pz: names = [x for x in (names or self.c.get("all_gpus") or []) if x not in pz] or ["(paused)"] if names else None
        if names: q["gpu_name"] = {"in": names}
        elif pz: q["gpu_name"] = {"notin": sorted(pz)}
        gi, go, hrs = self.c["profiles"].get(want.get("profile") or "light", [0, 0, 1])
        if want.get("in_gb") is not None: gi = float(want["in_gb"])   # (--in GB: what the job fetches, charged at each offer's download)
        out = []
        for o in self.call("POST", "bundles/", q).get("offers", []):
            if (o.get("storage_cost") or 0) > f["storage_usd_gb_month"]: continue
            stor = (o.get("storage_cost") or 0) * d / 730
            if bid:
                mb = o.get("min_bid") or o.get("dph_base") or o["dph_total"]
                o["_price"] = round(mb * self.c["bid_margin"] + 0.001, 4); o["_rate"] = o["_price"] + stor
            else:
                o["_price"] = None; o["_rate"] = o["dph_total"]
            down = max(o.get("inet_down") or 1, 1)
            if gi >= 5 and down < f["min_down_mbps_for_big"]: continue
            # (what the job costs here: the rate over its hours and its download time, plus its GB in and out)
            o["_score"] = o["_rate"] * (hrs + gi * 8000 / down / 3600) + gi * (o.get("inet_down_cost") or 0) \
                + go * (o.get("inet_up_cost") or 0)
            out.append(o)
        bt = self.boots(); bd = self.c.get("boot_default_s", 300); jh = max(float(hrs or 1), 0.1)
        for o in out:   # (the boot share of the job's hours, at the offer's rate)
            o["_boot_s"] = bt.get(o.get("machine_id"), bd); o["_score"] += o["_rate"] * o["_boot_s"] / 3600 / jh
            # (and its CPUs: a cold compile is CPU-bound - winding 25.7 s at 4 workers, 16.5 at 12, 13.9 at 32 and flat past
            # (a950, 2026-12-13) - charged as the compile seconds it adds against 32 cores, cold_compiles (3) a job)
            o["_cpu_s"] = self.c.get("cold_compiles", 3) * max(0.0, cold_s(o.get("cpu_cores_effective") or 8) - cold_s(32))
            o["_score"] += o["_rate"] * o["_cpu_s"] / 3600 / jh
        out.sort(key=lambda o: o["_score"])
        return out

    # ---- boot time: billed with nothing running (26% of billed time, 2026-12-13): each machine's boots kept, and an offer's
    # score charged its expected boot - the machine's mean, else boot_default_s - at its rate
    def boot(self, machine, secs):
        if machine is None: return
        with open(os.path.join(self.dir, "boots"), "a") as f: f.write(f"{int(time.time())} {machine} {int(secs)}\n")

    def boots(self):
        b = {}
        try:
            for l in open(os.path.join(self.dir, "boots")):
                p = l.split()
                if len(p) == 3: b.setdefault(int(p[1]), []).append(int(p[2]))
        except FileNotFoundError: pass
        return {m: sum(v[-5:]) / len(v[-5:]) for m, v in b.items()}

    # ---- instances
    def instances(self, all_labels=False):
        """ours on vast. A new instance is listed with no label for its first seconds (cq-q5, 22 s old, 2026-12-11): named
        from our create.json by its id - unnamed, it read as gone, and a fresh cq-q1 was destroyed 3 s after it came up"""
        p = self.c["label_prefix"]; ids = {}
        try:
            for n in os.listdir(self.dir):
                try: ids[json.load(open(os.path.join(self.dir, n, "create.json"))).get("id")] = p + n
                except Exception: pass
        except FileNotFoundError: pass
        out = self.call("GET", "instances/?owner=me").get("instances", [])
        for i in out:
            if not i.get("label") and i.get("id") in ids: i["label"] = ids[i["id"]]
        return [i for i in out if all_labels or (i.get("label") or "").startswith(p)]

    def find(self, name):
        """NAME: the instance it was rented as (create.json's id) when listed, else the first with its label; NAME#ID: that id"""
        ins = self.instances()
        if "#" in name: return next((i for i in ins if str(i.get("id")) == name.split("#", 1)[1]), None)
        try: cid = json.load(open(os.path.join(self.dir, name, "create.json"))).get("id")
        except Exception: cid = None
        return next((i for i in ins if cid is not None and i.get("id") == cid), None) or \
            next((i for i in ins if i.get("label") == self.c["label_prefix"] + name), None)

    def sshline(self, i):
        p = (i.get("ports") or {}).get("22/tcp"); ip = (i.get("public_ipaddr") or "").strip()
        if not p or not ip: return None
        port = p[0].get("HostPort") if isinstance(p, list) else p
        k = os.path.expanduser(self.c["ssh_key"])
        return (f'ssh -p {port} -i {k} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR '
                f'-o ConnectTimeout=10 -o ServerAliveInterval=30 -o ServerAliveCountMax=4 root@{ip} "$@"')

    def state(self, i):
        st = (i.get("actual_status") or i.get("cur_state") or "?").lower()
        if st == "offline": return st   # (the machine dropped off vast: not an outbid, its machine's fault)
        return "preempted" if i.get("is_bid") and st not in ("running", "loading", "created") else st

    def refresh(self):
        """every instance of ours: {name: (state, rate, instance)}; writes each running one's ssh line."""
        out = {}
        for i in self.instances():
            n = i["label"][len(self.c["label_prefix"]):]; d = os.path.join(self.dir, n); os.makedirs(d, exist_ok=True)
            s = self.sshline(i)
            # (only for the instance this name was rented as - create.json's id: a destroyed q0 still listed running wrote its
            # address over the new q0's, and jobs there met "connection refused" or ran on the old one, 2026-12-13)
            try: mine = json.load(open(os.path.join(d, "create.json"))).get("id") == i.get("id")
            except Exception: mine = False
            if s and mine and i.get("actual_status") == "running": open(os.path.join(d, "ssh"), "w").write(s + "\n")
            # (an instance under a name since rented again - a preempted q1 stopped, a new q1 up - is listed as NAME#ID: the
            # stray sweep destroys it by its id; under its name it hid behind the new one and billed its disk, 2026-12-14)
            try: cid = json.load(open(os.path.join(d, "create.json"))).get("id")
            except Exception: cid = None
            if cid is not None and not mine: out[f"{n}#{i.get('id')}"] = (self.state(i), i.get("dph_total") or 0, i)
            else: out[n] = (self.state(i), i.get("dph_total") or 0, i)
        return out

    def blacklist(self):
        try: ls = open(os.path.join(self.dir, "blacklist")).read().split("\n")
        except FileNotFoundError: return set()
        now = time.time(); days = self.c["blacklist_days"]; out = set()
        for l in ls:   # ("T MACHINE [HOURS]": HOURS the ban's own length, else blacklist_days)
            p = l.split()
            if len(p) in (2, 3) and p[1].isdigit() and now - int(p[0]) < (float(p[2]) * 3600 if len(p) == 3 else days * 86400): out.add(int(p[1]))
        return out

    def ban(self, machine, hours=None):
        open(os.path.join(self.dir, "blacklist"), "a").write(f"{int(time.time())} {machine}" + (f" {hours}" if hours else "") + "\n")

    def rent(self, name, want, purpose):
        """the cheapest offer for want, within the caps; waits for ssh (deploy_wait s, else destroyed and the machine
        left out for blacklist_days). Returns create.json's dict, or raises."""
        if self.find(name): raise RuntimeError(f"vast: {name} exists already")
        d = os.path.join(self.dir, name); os.makedirs(d, exist_ok=True)
        pk = open(os.path.expanduser(self.c["ssh_key"]) + ".pub").read().strip()
        bid = self.c["interruptible"] and not want.get("ondemand")
        # (every GPU it takes paused interruptible ([vast] paused_bid_gpus): on-demand - jobs 128/129 (-g 5090) found no offer for 46 h)
        pb = set(self.c.get("paused_bid_gpus") or [])
        if bid and pb and want.get("gpu") and set(want["gpu"]) <= pb: bid = False
        mine = {i.get("machine_id") for i in self.instances(all_labels=True)} | self.blacklist() | self.lacking(want.get("require") or [])
        tried = 0; capmsg = None; refused = 0
        offers = self.search(want, bid)
        if not offers and want.get("fallback"):   # (no default card offered - the 5060 Ti: the next cheapest class, said in the log)
            offers = self.search(dict(want, gpu=want["fallback"]), bid)
            if offers: print(f"vast: {name}: no {'/'.join(want.get('gpu') or [])} offer: from {'/'.join(want['fallback'])}", flush=True)
        # (a per-GPU price ceiling - [vast] price_ceiling_x (2) times the cheapest offer of that GPU this search could take:
        # a 5060 Ti rented at $0.535/h against $0.11 offers, no record of why, 2026-12-14) and a line in vast/rents.log a rent
        ok_ = [o for o in offers if o.get("machine_id") not in mine]
        low = {}
        for o in ok_: low[o.get("gpu_name")] = min(low.get(o.get("gpu_name"), 1e9), o["_rate"])
        cx = float(self.c.get("price_ceiling_x", 2.0)); skipped = len(offers) - len(ok_); over = 0
        for o in offers:
            if o.get("machine_id") in mine: continue
            if o["_rate"] > cx * low.get(o.get("gpu_name"), o["_rate"]): over += 1; continue
            # (a cap refusal tries the next offer, cheaper per hour though scored worse: job 1406's best-scored PRO 6000 was
            # $2.52/h, over the train cap, and its refusal raised while $1.40 offers that fit went untried, 2026-12-19)
            ok, msg = self.spend(o["_rate"], purpose, name)
            if not ok:
                capmsg = msg; refused += 1
                if refused >= 12: break   # (each check lists the account's instances: a bounded walk)
                continue
            tried += 1
            if tried > 4: break
            body = {"client_id": "me", "image": self.c["image"], "disk": float(want.get("disk") or self.c["disk_gb"]), "label": self.c["label_prefix"] + name,
                    "runtype": "args", "env": {"PUBLIC_KEY": pk, "-p 22:22": "1"}}
            if bid: body["price"] = o["_price"]
            r = self.call("PUT", f"asks/{o['id']}/", body)
            if not r.get("success") or not r.get("new_contract"):
                if r.get("new_contract"): self.call("DELETE", f"instances/{r['new_contract']}/")   # (never left behind)
                print(f"vast: offer {o['id']} refused", file=sys.stderr); self.unspend(name); continue
            info = {"id": r["new_contract"], "offer": o["id"], "rate": o["_rate"], "bid": bid, "t": int(time.time()),
                    "gpu": o.get("gpu_name"), "num_gpus": o.get("num_gpus"), "gpu_ram": o.get("gpu_ram"),
                    "pcie_bw": o.get("pcie_bw"), "gpu_lanes": o.get("gpu_lanes"), "machine": o.get("machine_id"), "cpu_ram": o.get("cpu_ram"),
                    "driver": o.get("driver_version"), "inet_down": o.get("inet_down"), "inet_up": o.get("inet_up"),
                    "disk": float(want.get("disk") or self.c["disk_gb"])}
            json.dump(info, open(os.path.join(d, "create.json"), "w"))
            print(f"vast: {name} = instance {info['id']}: {o.get('gpu_name')} x{o.get('num_gpus')} ${o['_rate']:.3f}/h", file=sys.stderr)
            try:
                with open(os.path.join(self.dir, "rents.log"), "a") as lf:
                    lf.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {name} {purpose} offer {o['id']} machine {o.get('machine_id')} "
                             f"{o.get('gpu_name')} x{o.get('num_gpus')} ${o['_rate']:.3f}/h {'bid' if bid else 'on-demand'} "
                             f"score {o.get('_score', 0):.4f} try {tried}; cheapest {o.get('gpu_name')} ${low.get(o.get('gpu_name'), 0):.3f}/h; "
                             f"{len(offers)} offers, {skipped} on our or banned machines, {over} over {cx:g}x; cpus {o.get('cpu_cores_effective')} "
                             f"boot {o.get('_boot_s', 0):.0f} s\n")
            except OSError: pass
            t_up = time.time()
            if self.wait_ssh(name, info["id"], self.c["deploy_wait"]):
                self.boot(o.get("machine_id"), time.time() - t_up)
                info["tags"] = self.probe(name); self.remember(o.get("machine_id"), info["tags"])
                # (--down: the download measured on the instance - an offer advertising 3.9 Gb/s fetched a job's bank at 22 MB/s
                # from the data host, job 1373's $0.85 with no step, 2026-12-19. Under [vast] speed_frac (0.5) of --down: destroyed,
                # the machine left out slow_ban_hours. Needs [vast] speedtest_url, a large file on the host the jobs fetch from)
                dm = float(want.get("down_mbps") or 0)
                if dm > 0 and self.c.get("speedtest_url"):
                    info["down_meas"] = self.speed(name)
                    if info["down_meas"] is not None and info["down_meas"] < dm * float(self.c.get("speed_frac", 0.5)):
                        print(f"vast: {name} downloads at {info['down_meas']:.0f} Mb/s (--down {dm:g}): destroyed, machine left out", file=sys.stderr)
                        self.call("DELETE", f"instances/{info['id']}/"); self.ban(o.get("machine_id"), hours=self.c.get("slow_ban_hours", 2)); self.unspend(name); continue
                json.dump(info, open(os.path.join(d, "create.json"), "w"))
                if set(want.get("require") or []) <= set(info["tags"]): return info
                print(f"vast: {name} lacks {sorted(set(want['require']) - set(info['tags']))} (tags {info['tags']}): destroyed, next offer", file=sys.stderr)
                self.call("DELETE", f"instances/{info['id']}/"); self.unspend(name); continue
            print(f"vast: {name} not up in {self.c['deploy_wait']} s: destroyed, machine left out", file=sys.stderr)
            # (slow to start - a large image pulled - is not a broken machine: left out 2 h, not blacklist_days)
            self.call("DELETE", f"instances/{info['id']}/"); self.ban(o.get("machine_id"), hours=self.c.get("slow_ban_hours", 2)); self.unspend(name)
            self.boot(o.get("machine_id"), self.c["deploy_wait"])
        if capmsg and not tried: raise RuntimeError(capmsg)
        raise RuntimeError("vast: no offer came up" if tried else "vast: no offer passes the filters")

    PROBE = r"""a=$(sed -n 's/^RmProfilingAdminOnly: *//p' /proc/driver/nvidia/params 2>/dev/null)
v=$(cat /sys/module/nvidia/version 2>/dev/null); b=
for d in /sys/bus/pci/devices/*; do
  [ "$(cat $d/vendor 2>/dev/null)" = 0x10de ] || continue
  case $(cat $d/class) in 0x030[02]*) ;; *) continue ;; esac
  set -- $(sed -n 2p $d/resource); b=$(( $2 - $1 + 1 )); break
done
echo "$a|$v|$b"
"""

    def probe(self, name):
        """the host's capability tags: prof (GPU performance counters open: RmProfilingAdminOnly 0), bar1-256m (no
        resizable BAR), drv-MAJOR."""
        f = os.path.join(self.dir, name, "ssh")
        import subprocess
        try: out = subprocess.run(["sh", f, self.PROBE], capture_output=True, text=True, timeout=60,
                                  stdin=subprocess.DEVNULL).stdout.strip().splitlines()[-1]
        except Exception: return []
        a, v, b = (out.split("|") + ["", "", ""])[:3]
        tags = []
        if a.strip() == "0": tags.append("prof")
        if b.strip().isdigit() and int(b) <= 256 << 20: tags.append("bar1-256m")
        if b.strip().isdigit() and int(b) > 256 << 20: tags.append("bar1-large")
        if v.strip(): tags.append("drv-" + v.strip().split(".")[0])
        return tags

    def speed(self, name):
        """the instance's download from [vast] speedtest_url, Mb/s: its first speedtest_mb MB (256), 30 s at most; None if it failed"""
        import subprocess
        mb = int(self.c.get("speedtest_mb", 256)); u = self.c["speedtest_url"]
        cmd = f"curl -sfL -r 0-{mb * 1048576 - 1} -m 30 -o /dev/null -w '%{{speed_download}}' '{u}'"
        try: out = subprocess.run(["sh", os.path.join(self.dir, name, "ssh"), cmd], capture_output=True, text=True, timeout=60,
                                  stdin=subprocess.DEVNULL).stdout.strip().split()[-1]
        except Exception: return None
        try: return float(out) * 8 / 1e6
        except ValueError: return None

    def remember(self, machine, tags):   # (a machine's tags, for searches that require one: STATE/vast/machines.json)
        p = os.path.join(self.dir, "machines.json")
        try: m = json.load(open(p))
        except Exception: m = {}
        m[str(machine)] = {"tags": tags, "t": int(time.time())}
        json.dump(m, open(p + ".t", "w")); os.replace(p + ".t", p)

    def lacking(self, require):   # machines known to lack a required tag
        try: m = json.load(open(os.path.join(self.dir, "machines.json")))
        except Exception: return set()
        return {int(k) for k, v in m.items() if k.isdigit() and not set(require) <= set(v["tags"])}

    def wait_ssh(self, name, iid, secs):
        t0 = time.time(); f = os.path.join(self.dir, name, "ssh")
        while time.time() - t0 < secs:
            self.refresh()
            if os.path.exists(f) and os.system(f"sh {f} 'echo up' 2>/dev/null | grep -q up") == 0: return True
            i = next((x for x in self.instances() if x["id"] == iid), None)
            if i is None and time.time() - t0 > 90: return False
            if i and (i.get("status_msg") or "").lower().startswith("error"): return False
            time.sleep(15)
        return False

    def destroy(self, name):
        i = self.find(name)
        if "#" not in name:
            try: os.remove(os.path.join(self.dir, name, "ssh"))
            except FileNotFoundError: pass
        if i: self.call("DELETE", f"instances/{i['id']}/")
        return bool(i)

    # ---- money
    def credit(self):
        return self.call("GET", "users/current/").get("credit", 0)

    def budget(self, credit):
        b = self.c["budget"]; ph = b.get("phase")
        if not ph or ph not in b: return (ph, 0.0, 0.0, 0.0)
        dollars, start = b[ph]["dollars"], b[ph]["start_credit"]
        spent = max(start - credit, 0.0); fr = spent / dollars if dollars else 0.0
        wl = os.path.join(self.dir, "budget.warned")
        try: done = set(open(wl).read().split())
        except FileNotFoundError: done = set()
        for lv in (50, 75, 90, 100):
            k = f"{ph}:{lv}"
            if fr * 100 >= lv and k not in done:
                msg = (f"{time.strftime('%m-%d %H:%M')} budget WARNING: {ph} at {fr * 100:.0f} % (${spent:.2f} of ${dollars:.0f})"
                       + (": non-gate rentals paused" if lv == 100 else ""))
                open(os.path.join(self.dir, "budget.log"), "a").write(msg + "\n"); open(wl, "a").write(k + "\n")
        return (ph, spent, dollars, fr)

    def spend(self, rate, purpose, name):
        """may an instance of RATE $/h for PURPOSE start? The live rate of every instance on the account (any label: other
        tools' too) counts against the total; ours by purpose (create.json) against the purpose's cap; approvals of the
        last 5 min count as live (two rentals at once must not both fit)."""
        import fcntl
        lk = open(os.path.join(self.dir, "spend.lock"), "w"); fcntl.flock(lk, fcntl.LOCK_EX)
        ins = self.instances(all_labels=True); live = {}; total = 0.0
        for i in ins:
            total += i.get("dph_total") or 0
            lb = i.get("label") or ""
            if lb.startswith(self.c["label_prefix"]):
                p = self.purpose_of(lb[len(self.c["label_prefix"]):]); live[p] = live.get(p, 0) + (i.get("dph_total") or 0)
        L = os.path.join(self.dir, "spend.ledger"); now = int(time.time()); keep = []
        labels = {i.get("label") for i in ins}
        for ln in (open(L).read().splitlines() if os.path.exists(L) else []):
            p = ln.split()
            # (one approval a name: a renter's next offer replaces its last)
            if len(p) >= 4 and int(p[0]) > now - 300 and self.c["label_prefix"] + p[3] not in labels and p[3] != name: keep.append(ln)
        pend = {}
        for l in keep: p = l.split(); pend[p[2]] = pend.get(p[2], 0) + float(p[1])
        caps = self.c["caps"]; credit = self.credit(); ph, sp, bd, bfr = self.budget(credit)
        cap = caps.get(purpose, caps.get("general", caps["total"]))
        ok = live.get(purpose, 0) + pend.get(purpose, 0) + rate <= cap and total + sum(pend.values()) + rate <= caps["total"] \
            and credit > 5 and (bfr < 1.0 or purpose == "gate")
        if ok: keep.append(f"{now} {rate} {purpose} {name}")
        open(L, "w").write("".join(l + "\n" for l in keep))
        if ok: open(os.path.join(self.dir, name + ".purpose"), "w").write(purpose)
        return ok, ("" if ok else f"spend: {purpose} +${rate:.3f}/h passes its cap ${cap:.2f}, the total ${caps['total']:.2f}, "
                    f"the credit, or the {ph} budget")

    def unspend(self, name):
        """a rental that did not come up: its approval leaves the ledger (it would count as live for 5 min, and three failed
        tries in a row then refused the next under the cap)"""
        import fcntl
        lk = open(os.path.join(self.dir, "spend.lock"), "w"); fcntl.flock(lk, fcntl.LOCK_EX)
        L = os.path.join(self.dir, "spend.ledger")
        if not os.path.exists(L): return
        keep = [l for l in open(L).read().splitlines() if not (len(l.split()) >= 4 and l.split()[3] == name)]
        open(L, "w").write("".join(l + "\n" for l in keep))

    def purpose_of(self, name):
        try: return open(os.path.join(self.dir, name + ".purpose")).read().strip()
        except FileNotFoundError: return "general"

    def money(self):
        credit = self.credit(); ins = self.instances(all_labels=True)
        ph, sp, bd, fr = self.budget(credit)
        by = {}
        for i in ins:
            lb = i.get("label") or ""
            p = self.purpose_of(lb[len(self.c["label_prefix"]):]) if lb.startswith(self.c["label_prefix"]) else "other"
            by[p] = by.get(p, 0) + (i.get("dph_total") or 0)
        return {"credit": credit, "burn": sum(by.values()), "by_purpose": by, "caps": self.c["caps"],
                "budget": {"phase": ph, "spent": sp, "dollars": bd, "frac": fr}}
