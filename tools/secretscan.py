#!/usr/bin/env python3
"""secretscan.py [--staged | --all | FILE...]: fail (exit 1) if a file holds what must never be in this public repository:
tokens and keys, private IP addresses, home-directory paths, e-mail addresses (but GitHub noreply ones), and every pattern
of the site's own list - a gitignored file, .secret-patterns at the repository root or $COORD_SECRET_PATTERNS, one regular
expression a line (hostnames, usernames, key-file paths, the owner's e-mail): kept out of the repository itself.
The pre-commit hook (hooks/pre-commit; `git config core.hooksPath hooks`) runs it on the staged files; tests run --all."""
import os, re, subprocess, sys

GENERIC = [
    (r"\bhf_[A-Za-z0-9]{20,}", "a Hugging Face token"),
    (r"\bgh[pousr]_[A-Za-z0-9]{20,}", "a GitHub token"),
    (r"\bsk-[A-Za-z0-9_-]{20,}", "an API key"),
    (r"\bAKIA[0-9A-Z]{16}\b", "an AWS key"),
    (r"-----BEGIN [A-Z ]*PRIVATE KEY-----", "a private key"),
    (r"(?i)\bbearer\s+[A-Za-z0-9._-]{20,}", "a bearer token"),
    (r"\b[a-f0-9]{64}\b(?!.*sha256)", "a 64-hex secret (a vast key's shape)"),
    (r"\b(10\.\d{1,3}|192\.168|172\.(1[6-9]|2\d|3[01]))\.\d{1,3}\.\d{1,3}\b", "a private IP address"),
    (r"/home/[a-z_][a-z0-9_-]*", "a home-directory path"),
    (r"(?<![A-Za-z0-9._%+-])(?!noreply@anthropic\.com)[A-Za-z0-9._%+-]+@(?!users\.noreply\.github\.com)[A-Za-z0-9.-]+\.[a-z]{2,}",
     "an e-mail address"),
]

def patterns(root):
    out = [(re.compile(p), why) for p, why in GENERIC]
    for f in (os.environ.get("COORD_SECRET_PATTERNS"), os.path.join(root, ".secret-patterns")):
        if f and os.path.exists(f):
            for l in open(f).read().splitlines():
                if l.strip() and not l.startswith("#"): out.append((re.compile(l.strip(), re.I), "a site pattern"))
    return out

def main(a):
    root = subprocess.run(["git", "rev-parse", "--show-toplevel"], capture_output=True, text=True).stdout.strip() or "."
    if not a or a[0] == "--staged":
        files = subprocess.run(["git", "diff", "--cached", "--name-only", "--diff-filter=ACMR"], capture_output=True, text=True, cwd=root).stdout.split()
        read = lambda f: subprocess.run(["git", "show", ":" + f], capture_output=True, cwd=root).stdout
    elif a[0] == "--all":
        files = subprocess.run(["git", "ls-files"], capture_output=True, text=True, cwd=root).stdout.split()
        read = lambda f: open(os.path.join(root, f), "rb").read()
    else:
        files = a; read = lambda f: open(f, "rb").read()
    pats = patterns(root); bad = 0
    msg = subprocess.run(["git", "log", "-1", "--format=%an %ae %B"], capture_output=True, text=True, cwd=root).stdout if "--all" in a else ""
    for f in files:
        try: t = read(f).decode(errors="replace")
        except Exception: continue
        for n, l in enumerate(t.splitlines(), 1):
            for p, why in pats:
                if p.search(l):
                    print(f"secretscan: {f}:{n}: {why}", file=sys.stderr); bad += 1
    for p, why in pats:
        if msg and p.search(msg): print(f"secretscan: the last commit's author or message: {why}", file=sys.stderr); bad += 1
    if bad: print(f"secretscan: {bad} finding(s): not committed. Move site specifics into the gitignored config.", file=sys.stderr)
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
