#!/bin/sh
set -eu

patterns=${1:-${AW_LEAK_WORDLIST:-}}
if [ -z "$patterns" ] || [ ! -f "$patterns" ]; then
    echo "usage: $0 WORDLIST (or set AW_LEAK_WORDLIST)" >&2
    exit 2
fi

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
failed=0

python3 - "$root" "$patterns" <<'PY'
import os
import re
import sys
import zipfile

root, wordlist = sys.argv[1:]
with open(wordlist, encoding="utf-8") as f:
    patterns = [re.compile(line.rstrip("\n"), re.I) for line in f if line.strip()]
hits = []
for base, dirs, files in os.walk(root):
    dirs[:] = [d for d in dirs if d != ".git" and d != "__pycache__"]
    for name in files:
        path = os.path.join(base, name)
        try:
            raw = open(path, "rb").read()
        except OSError:
            continue
        members = []
        if zipfile.is_zipfile(path):
            try:
                with zipfile.ZipFile(path) as archive:
                    members = [(entry.filename, archive.read(entry)) for entry in archive.infolist()
                               if not entry.is_dir()]
            except (OSError, zipfile.BadZipFile):
                pass
        if not members:
            members = [(os.path.relpath(path, root), raw)]
        for member, content in members:
            text = content.decode("utf-8", "replace")
            for number, line in enumerate(text.splitlines(), 1):
                if any(pattern.search(line) for pattern in patterns):
                    hits.append("%s:%d:%s" % (os.path.relpath(path, root), number, member))
if hits:
    for hit in hits:
        print(hit)
    sys.exit(1)
PY

cd "$root"
for rev in $(git rev-list --all --reflog 2>/dev/null || true); do
    if git grep -n -I -i -E -f "$patterns" "$rev" -- .; then
        failed=1
    fi
done
if git log --all --reflog --format='%H%n%an%n%ae%n%B' 2>/dev/null | grep -n -i -E -f "$patterns"; then
    failed=1
fi
if [ "$failed" -ne 0 ]; then
    exit 1
fi
echo "leakcheck: clean"
