# coordinator

One queue for every agent's jobs, across local GPU slots and rented cloud instances (vast.ai now). Agents submit and
keep working. The scheduler places each job: by priority class, then fair share between owners, then the cheapest host
that fits. It rents and destroys instances within per-purpose spend caps and a budget. A read-only dashboard shows jobs,
machines, money and run feeds.

    coord submit -k perf -r myrepo -s <sha> -v MCC=abc1234 -g "RTX 5090" -F build/out.txt -- make bench   # prints an id
    coord wait 12 ; coord fetch 12 ; coord logs 12 -f ; coord ls ; coord pools ; coord cancel 12
    coord submit -A -k perf -r myrepo -s <sha> -- ./bench a -- ./bench b    # an A/B: both arms on one host, in turn
    coord note agent-7 "tuning conv kernels, ETA 20 min"                    # the dashboard's agents panel
    coord daemon            # the scheduler (one per site; see contrib/coord.service)
    coord web               # the dashboard on 127.0.0.1 (ssh -L 8765:localhost:8765 HOST)

- Requirements: Python 3.11+, SQLite, ssh. Nothing else.
- Configuration: everything site-specific is in a TOML file outside the repository (`$COORD_CONFIG`, default
  `~/.config/coordinator/config.toml`); see `config.example.toml`.
- Design: `docs/design.md`.

This repository is public. Run `git config core.hooksPath hooks`: the hooks scan every commit for secrets and site
specifics (`tools/secretscan.py`; put your site's own patterns in the gitignored `.secret-patterns`). `tests/run.sh`
runs the scan over the whole tree, plus an end-to-end test on local CPU slots. `microbuild test :all` (BUILD; github.com/SuperOptimizer/microbuild)
runs every tests/*.sh in parallel, each cached by the tree's content: an unchanged tree reruns none. Not on a machine
where a site's daemon runs (tests/lib.sh refuses).
