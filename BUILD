# coordinator for microbuild (github.com/SuperOptimizer/microbuild). Python: nothing is compiled or packaged (a checkout
# runs as it is: coord, coordinator/cli.py), so what microbuild does here is the tests, each cached by the content of
# the tree it reads: an unchanged tree reruns none.
#   microbuild test :all       every test (tests/*.sh; run.sh also the secret scan)
#   microbuild test :run       one
# They refuse a machine where a site's coordinator daemon runs (tests/lib.sh): run them elsewhere.
SRC = glob(["**"], exclude = ["build/**", ".git/**", "state/**", "vast/**"])
ENV = {"TMPDIR": env("TMPDIR", "/tmp"), "PATH": env("PATH", "/usr/bin:/bin")}

test(name = "secretscan", cmd = ["python3", "tools/secretscan.py", "--all"], data = SRC)
test(name = "cache", cmd = ["sh", "tests/cache.sh"], data = SRC, env = ENV)
test(name = "cancel", cmd = ["sh", "tests/cancel.sh"], data = SRC, env = ENV)
test(name = "capwait", cmd = ["sh", "tests/capwait.sh"], data = SRC, env = ENV)
test(name = "disk", cmd = ["sh", "tests/disk.sh"], data = SRC, env = ENV)
test(name = "down", cmd = ["sh", "tests/down.sh"], data = SRC, env = ENV)
test(name = "eff", cmd = ["sh", "tests/eff.sh"], data = SRC, env = ENV)
test(name = "fallback", cmd = ["sh", "tests/fallback.sh"], data = SRC, env = ENV)
test(name = "pcie", cmd = ["sh", "tests/pcie.sh"], data = SRC, env = ENV)
test(name = "ram", cmd = ["sh", "tests/ram.sh"], data = SRC, env = ENV)
test(name = "gate", cmd = ["sh", "tests/gate.sh"], data = SRC, env = ENV)
test(name = "gpuname", cmd = ["sh", "tests/gpuname.sh"], data = SRC, env = ENV)
test(name = "health", cmd = ["sh", "tests/health.sh"], data = SRC, env = ENV)
test(name = "hunghealth", cmd = ["sh", "tests/hunghealth.sh"], data = SRC, env = ENV)
test(name = "keep", cmd = ["sh", "tests/keep.sh"], data = SRC, env = ENV)
test(name = "lock", cmd = ["sh", "tests/lock.sh"], data = SRC, env = ENV)
test(name = "neverran", cmd = ["sh", "tests/neverran.sh"], data = SRC, env = ENV)
test(name = "reserve", cmd = ["sh", "tests/reserve.sh"], data = SRC, env = ENV)
test(name = "resume", cmd = ["sh", "tests/resume.sh"], data = SRC, env = ENV)
test(name = "run", cmd = ["sh", "tests/run.sh"], data = SRC, env = ENV)
test(name = "runs", cmd = ["sh", "tests/runs.sh"], data = SRC, env = ENV)
test(name = "setup", cmd = ["sh", "tests/setup.sh"], data = SRC, env = ENV)
test(name = "ship", cmd = ["sh", "tests/ship.sh"], data = SRC, env = ENV)
test(name = "staleexit", cmd = ["sh", "tests/staleexit.sh"], data = SRC, env = ENV)
test(name = "web", cmd = ["sh", "tests/web.sh"], data = SRC, env = ENV)
filegroup(name = "all", srcs = [":secretscan", ":cache", ":cancel", ":capwait", ":disk", ":down", ":eff", ":fallback", ":gate", ":gpuname", ":health", ":hunghealth", ":keep", ":lock", ":neverran", ":pcie", ":ram", ":reserve", ":resume", ":run", ":runs", ":setup", ":ship", ":staleexit", ":web"])
