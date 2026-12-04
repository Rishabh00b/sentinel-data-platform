"""Check reachable Git blobs for dataset files and common credential formats."""
import re
import subprocess
from pathlib import PurePosixPath

PATTERNS = {
    "private key": rb"-----BEGIN (?:RSA |EC |OPENSSH |DSA |ENCRYPTED )?PRIVATE KEY-----",
    "GitHub token": rb"\b(?:gh[pousr]_[a-zA-Z0-9]{36,}|github_pat_[a-zA-Z0-9_]{60,})\b",
    "AWS access key": rb"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b",
    "Slack token": rb"\bxox[baprs]-[A-Za-z0-9-]{16,}\b",
    "JWT": rb"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{16,}\b",
    "dataset header": (rb"step,type,amount,nameOrig," rb"oldbalanceOrg,newbalanceOrig,nameDest"),
}
BLOCKED_SUFFIXES = {".csv",".zip",".parquet",".sqlite",".db",".jks",".p12",".pem"}

def git(*args):
    return subprocess.check_output(["git",*args])

def main():
    files = {}
    for entry in git("rev-list","--objects","--all","HEAD").splitlines():
        ident, _, path = entry.partition(b" ")
        if path:
            files[ident] = path.decode("utf-8",errors="replace")
    violations = []
    checked = 0
    for ident,path in files.items():
        object_id = ident.decode()
        if git("cat-file","-t",object_id).strip() != b"blob":
            continue
        checked += 1
        filename = PurePosixPath(path)
        if filename.suffix.lower() in BLOCKED_SUFFIXES or filename.name == ".env":
            violations.append((object_id,path,"restricted filename"))
        size = int(git("cat-file","-s",object_id))
        if size > 10_000_000:
            violations.append((object_id,path,"large blob requires manual review"))
            continue
        content = git("cat-file","blob",object_id)
        for name,pattern in PATTERNS.items():
            if re.search(pattern,content):
                violations.append((object_id,path,name))
    for finding in violations:
        print(" ".join(finding))
    print(f"Scanned {checked} reachable blobs. Findings: {len(violations)}")
    return bool(violations)

if __name__ == "__main__":
    raise SystemExit(main())
