"""Looks for secrets and personal details in a folder. Values are never printed. Args: folder, old repo (to learn the leaked values).
Personal words to look for are kept outside the project, one per line, in %LOCALAPPDATA%/polymarket-tracker/private-words.txt."""
import os,re,sys,subprocess,pathlib,collections,concurrent.futures as cf
root,old=pathlib.Path(sys.argv[1]),pathlib.Path(sys.argv[2])
W=pathlib.Path(os.environ["LOCALAPPDATA"])/"polymarket-tracker"/"private-words.txt"
if not W.exists(): sys.exit(f"STOPPED: list the personal words to look for in {W}")
words="|".join(W.read_text(encoding="utf-8").split())
def git(d,*a): return subprocess.run(["git","-C",str(d),*a],capture_output=True).stdout.decode("utf-8","replace")
known=set()
for d in (old,old/"polymarket"):                          # values we removed, and anything ever stored in a secrets file
    for l in git(d,"diff","-U0","36d0ffe" if d==old else "e43dc9a").splitlines():
        if l.startswith("-") and not l.startswith("---"): known|=set(re.findall(r"(?:0x)?[0-9a-fA-F]{64}\b|\b[1-9A-HJ-NP-Za-km-z]{60,100}\b",l))
    for c in git(d,"log","--all","--format=%H","--",".rh_env",".env").split():
        for f in (".rh_env",".env"):
            for l in git(d,"show",f"{c}:{f}").splitlines():
                if "=" in l and len(v:=l.split("=",1)[1].strip().strip("\"'"))>=6: known.add(v)
known|={k[2:] for k in known if k.startswith("0x")}
P={"private key shape":r"(?i)(?:priv|secret|\bpk\b|key)[^\n]{0,40}?(?:0x)?\b[0-9a-f]{64}\b","long base58":r"\b[1-9A-HJ-NP-Za-km-z]{85,90}\b","token":r"\bsk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|xox[bp]-[\w-]{10,}|AKIA[0-9A-Z]{16}|AIza[\w-]{30,}|\b\d{8,10}:[\w-]{35}\b|\beyJ[\w-]{20,}\.",
 "assigned secret":r"(?i)(?:private_?key|secret|passphrase|passw(?:or)?d|api_?key|bot_?token|mnemonic|seed_?phrase)[\"']?\s*[:=]\s*[\"'][^\"'\s{}<>$]{10,}[\"']","service url key":r"(?i)(?:infura|alchemy|quiknode|quicknode|ankr|helius|tenderly|chainstack|drpc)[\w./-]*[/=][A-Za-z0-9_-]{16,}",
 "email":r"(?i)\b(?!noreply@)[\w.%+-]+@[a-z0-9-]+\.(?:com|in|org|net|edu|io|co)\b","owner names":"(?i)"+words,"other user path":r"/Users/[A-Za-z0-9_.-]+"}
def one(p):
    s=p.read_bytes().decode("utf-8","replace"); out=[]
    out+=[("KNOWN LEAKED VALUE",0) for k in known if k in s]
    if len(s)>3e6: return p,out
    for n,r in P.items():
        for i,l in enumerate(s.splitlines(),1):
            for m in re.finditer(r,l[:3000]): out.append((n,i,m.group()[:12]+"…" if n in("owner names","email","other user path","service url key") else re.sub(r"[\"'][^\"']*[\"']?$","'…'",m.group())[:40] if n=="assigned secret" else ""))
    return p,out
fs=[p for p in root.rglob("*") if p.is_file() and not {".git","__pycache__"}&set(p.parts)]
print("files",len(fs),"known leaked values to look for",len(known)); c=collections.defaultdict(list)
with cf.ThreadPoolExecutor(4) as ex:
    for p,o in ex.map(one,fs):
        for x in o: c[x[0]].append((str(p.relative_to(root)).replace("\\","/"),*x[1:]))
for n,v in c.items():
    print(f"\n== {n}: {len(v)}")
    if n=="other user path": print(collections.Counter(x[2] for x in v).most_common(6)); continue
    for x in v[:25]: print("  ",*x)
sys.exit(bool(c.get("KNOWN LEAKED VALUE") or c.get("token") or c.get("private key shape") or c.get("email") or c.get("owner names")))
