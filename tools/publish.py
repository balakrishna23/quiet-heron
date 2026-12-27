"""Updates the private GitHub copy from this folder.   python tools/publish.py "what changed"
It copies the project into a temporary clone, checks it for keys and passwords, and only then commits and pushes.
Bets, logs and live web pages that change every few minutes are left out. The old repo is never touched."""
import pathlib, re, shutil, subprocess, sys, tempfile

HERE = pathlib.Path(__file__).resolve().parents[1]
REPO = "balakrishna23/polymarket-lab"
OLD, ENGINE = HERE / "polymarket", HERE / "polymarket" / "polymarket"
OURS = ["README.md", "CHANGES.md", ".gitignore", ".gitattributes", "requirements-engine.txt", "docs", "research", "telegram", "tools", ".claude/skills"]
SKIP = re.compile(r"__pycache__|\.pytest_cache|\.pyc$|research/(live|fast)-test/[^/]*\.html$|tracker/log\.txt$|\.part$|\.tmp$")
EMAIL = ("docs/reports/SAFEGUARDS.md", "scheduled/drift-trade-report/SKILL.md", "scheduled/paisal-copy-trade-optimizer/SKILL.md")
HAD_KEYS = ("helpers/helper_close_losers.py", "docs/deploy_to_local.md", "docs/local_setup.md")
SIGN = "\n\nCo-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>"


def git(where, *a):
    r = subprocess.run(["git", "-C", str(where), *a], capture_output=True)
    if r.returncode:
        sys.exit(f"git {a[0]} failed: {r.stderr.decode('utf-8', 'replace')[-600:]}")
    return r.stdout


def names(where, *a):
    return [x for x in git(where, *a).decode("utf-8").split("\0") if x]


def old_code(out, original):
    """The old project and its engine. original: as received, except for the keys."""
    for src, dst in ((OLD, out / "polymarket"), (ENGINE, out / "polymarket" / "polymarket")):
        tree = [x.split("\t", 1) for x in names(src, "ls-tree", "-r", "-z", "HEAD")]
        files = [n for info, n in tree if info.split()[1] == "blob"]
        if not original:
            files = [n for n in files if (src / n).exists()] + names(src, "ls-files", "-z", "--others", "--exclude-standard")
        for n in files:
            t = dst / n
            t.parent.mkdir(parents=True, exist_ok=True)
            if original and not (src == OLD and n in HAD_KEYS):
                t.write_bytes(git(src, "show", f"HEAD:{n}"))
            else:
                shutil.copyfile(src / n, t)
    for n in EMAIL:
        t = out / "polymarket" / n
        t.write_bytes(re.sub(rb"[\w.%+-]+@[\w-]+\.[\w.]*\w", b"OWNER_EMAIL", t.read_bytes()))


def our_work(out):
    for n in OURS:
        for p in [HERE / n] if (HERE / n).is_file() else (HERE / n).rglob("*"):
            r = p.relative_to(HERE).as_posix()
            if p.is_file() and not SKIP.search(r):
                (out / r).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(p, out / r)


def commit(out, text):
    if subprocess.run([sys.executable, "-X", "utf8", str(HERE / "tools" / "scan.py"), str(out), str(OLD)]).returncode:
        sys.exit("STOPPED: a key, password or token was found. Nothing was uploaded.")
    git(out, "add", "-A", "-f")
    for src, pre in ((OLD, "polymarket/"), (ENGINE, "polymarket/polymarket/")):
        run = [pre + x.split("\t", 1)[1] for x in names(src, "ls-tree", "-r", "-z", "HEAD") if x.startswith("100755") and (out / (pre + x.split("\t", 1)[1])).exists()]
        if run:
            git(out, "update-index", "--chmod=+x", *run)
    if not git(out, "status", "--porcelain").strip():
        sys.exit("Nothing has changed.")
    git(out, "commit", "-q", "-m", text + SIGN)


def clear(out):
    for p in out.iterdir():
        if p.name != ".git":
            shutil.rmtree(p) if p.is_dir() else p.unlink()


def main():
    out = pathlib.Path(tempfile.mkdtemp(prefix="polymarket-lab-")) / "repo"
    subprocess.run(["gh", "repo", "clone", REPO, str(out), "--", "-q"], check=True)
    git(out, "config", "user.name", "balakrishna23")
    git(out, "config", "user.email", "201692132+balakrishna23@users.noreply.github.com")     # keeps the real address private
    clear(out)
    old_code(out, False); our_work(out)
    commit(out, sys.argv[1])
    git(out, "push", "-q", "origin", "HEAD:main")
    print("Uploaded to", REPO, git(out, "log", "-1", "--format=%h %s").decode().strip())


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main()
