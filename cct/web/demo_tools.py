"""Small, read-mostly helpers used by the web terminal's demo scenes (`cct web --demo`).

Run as `python -m cct.web.demo_tools <command> ...`. Each command does one visible thing and
prints what it did, so a viewer can follow every step:

  tree <dir>                         tree-style listing with file sizes
  flip-byte <dir>                    change one digit in the first data file under <dir>
  set-number <yaml> <key> <value>    rewrite the first `key: <int>` line in a YAML file
  sharing <rules-dir> <spec> <p>...  each platform's public sharing rule, and whether the
                                     study in <spec> collected it
  pins <real-rules> <copy-rules> <platform>
                                     the signed content hash vs. each file's current hash

The demo scenes only point these at copies under the demo scratch directory; they never edit
the repository's rules/ or a study's data. No environment variables are read or printed.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml


def _size(n: int) -> str:
    return f"{n} B" if n < 1024 else f"{n / 1024:.1f} KiB"


def tree(root: Path) -> int:
    print(f"{root.name}/")

    def walk(d: Path, prefix: str) -> None:
        kids = sorted(d.iterdir(), key=lambda p: (p.is_file(), p.name))
        for i, p in enumerate(kids):
            last = i == len(kids) - 1
            branch = "└── " if last else "├── "
            if p.is_dir():
                print(f"{prefix}{branch}{p.name}/")
                walk(p, prefix + ("    " if last else "│   "))
            else:
                print(f"{prefix}{branch}{p.name}  ({_size(p.stat().st_size)})")

    walk(root, "")
    files = [p for p in root.rglob("*") if p.is_file()]
    print(f"\n{len(files)} files, {_size(sum(p.stat().st_size for p in files))}")
    return 0


def flip_byte(data_dir: Path) -> int:
    files = sorted(p for p in data_dir.rglob("*") if p.is_file())
    if not files:
        print(f"no data files under {data_dir}")
        return 1
    target = files[0]
    raw = bytearray(target.read_bytes())
    # The last digit in the file: a count in a CSV, so the file stays well-formed.
    idx = next((i for i in range(len(raw) - 1, -1, -1) if chr(raw[i]).isdigit()), len(raw) - 1)
    old = raw[idx]
    raw[idx] = ord(str((int(chr(old)) + 1) % 10)) if chr(old).isdigit() else old ^ 1
    target.write_bytes(bytes(raw))
    rel = target.relative_to(data_dir.parent)
    print(f"changed 1 byte in {rel} at offset {idx}: {chr(old)!r} -> {chr(raw[idx])!r}")
    return 0


def set_number(path: Path, key: str, value: str) -> int:
    if not value.isdigit():
        print("value must be a whole number")
        return 2
    text = path.read_text(encoding="utf-8")
    pattern = re.compile(rf"(?m)^(\s*{re.escape(key)}:\s*)(\d+)")
    m = pattern.search(text)
    if m is None:
        print(f"{key}: not found in {path.name}")
        return 1
    line = text.count("\n", 0, m.start()) + 1
    path.write_text(text[: m.start(2)] + value + text[m.end(2) :], encoding="utf-8")
    print(f"{path.name} line {line}: {key}: {int(m.group(2)):,} -> {int(value):,}")
    return 0


_MODES = {
    "ids_only": "IDs only (others rehydrate through the API)",
    "aggregates_only": "aggregate counts only",
    "fields": "listed fields only",
    "none": "nothing",
}


def sharing(rules_dir: Path, spec: Path, platforms: list[str]) -> int:
    collected = {s["platform"] for s in (yaml.safe_load(spec.read_text()) or {}).get("sources", [])}
    print(f"{'platform':<10} {'in this run':<12} public package may contain")
    for name in platforms:
        data = yaml.safe_load((rules_dir / "platforms" / f"{name}.yaml").read_text()) or {}
        rule = data.get("sharing")
        here = "yes" if name in collected else "no"
        if not rule:
            print(f"{name:<10} {here:<12} excluded: no cited sharing clause (fail closed)")
            continue
        mode = _MODES.get(rule.get("public", ""), rule.get("public", "?"))
        cite = (rule.get("citations") or {}).get("public") or (rule.get("sources") or [""])[0]
        print(f"{name:<10} {here:<12} {mode}")
        print(f"{'':<23} clause: {cite}")
    return 0


def pins(real_dir: Path, copy_dir: Path, platform: str) -> int:
    from cct.core.rules import load_platform_rules

    for label, d in (("real rules/", real_dir), ("edited copy", copy_dir)):
        r = load_platform_rules(d / "platforms" / f"{platform}.yaml")
        signed = r.reviews[-1].content_sha256 if r.reviews else None
        now = r.content_sha256 or ""
        same = signed == now
        print(
            f"{label:<12} signed {str(signed)[:12]}…  content now {now[:12]}…  "
            + ("match: sign-off covers this file" if same else "DIFFERENT: sign-off void")
        )
    return 0


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    cmd, args = argv[0], argv[1:]
    if cmd == "tree" and len(args) == 1:
        return tree(Path(args[0]))
    if cmd == "flip-byte" and len(args) == 1:
        return flip_byte(Path(args[0]))
    if cmd == "set-number" and len(args) == 3:
        return set_number(Path(args[0]), args[1], args[2])
    if cmd == "sharing" and len(args) >= 3:
        return sharing(Path(args[0]), Path(args[1]), args[2:])
    if cmd == "pins" and len(args) == 3:
        return pins(Path(args[0]), Path(args[1]), args[2])
    print(f"unknown or malformed command: {' '.join(argv)}")
    return 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main(sys.argv[1:]))
