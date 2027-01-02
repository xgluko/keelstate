#!/usr/bin/env python3
"""Check documentation consistency and per-release documentation sign-off.

  python3 scripts/check_release_docs.py ci
  python3 scripts/check_release_docs.py init v0.1.4
  python3 scripts/check_release_docs.py refresh v0.1.4
  python3 scripts/check_release_docs.py release v0.1.4

Only the Python standard library is required.
"""
import argparse
import datetime
import hashlib
import json
import re
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath

ITEMS = (
    "readme", "shared_readme", "docs", "dashboard", "measured_results",
    "rust_vs_python", "blood_vs_rust", "known_issues", "release_notes",
)
MEASURED = ("dashboard", "measured_results", "rust_vs_python", "blood_vs_rust")
STATUSES = ("updated", "rechecked-unchanged")
LEGACY = ("v0.1.0", "v0.1.1", "v0.1.2", "v0.1.3")
VERSION = re.compile(r"v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([0-9A-Za-z]+(?:[.-][0-9A-Za-z]+)*))?")
IMAGE_EXT = {".svg", ".png", ".jpg", ".jpeg", ".webp", ".gif", ".avif"}
RAW = re.compile(r"https://raw\.githubusercontent\.com/xgluko/(keelstate(?:-rs|-blood)?)/([A-Za-z0-9_.-]+)/(.+)")
REVIEW_DIR = "docs/release-review"
BT = chr(96)


class CheckError(Exception):
    pass


def parse_version(value):
    m = VERSION.fullmatch(value) if isinstance(value, str) else None
    if not m:
        raise CheckError(f"invalid version: {value!r}; expected vMAJOR.MINOR.PATCH")
    return tuple(int(m.group(i)) for i in (1, 2, 3)), m.group(4)


def safe_relative(path):
    p = PurePosixPath(path)
    if not path or p.is_absolute() or ".." in p.parts or "\\" in path:
        raise CheckError(f"unsafe path: {path}")
    return path


class Images(HTMLParser):
    def __init__(self):
        super().__init__()
        self.images = []
        self.sources = []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "picture":
            self.sources = []
        elif tag == "source" and a.get("srcset"):
            for part in a["srcset"].split(","):
                if part.strip():
                    self.sources.append(part.strip().split()[0])
        elif tag == "img" and a.get("src"):
            alt = (a.get("alt") or "").strip()
            self.images.append((a["src"], alt))
            self.images.extend((s, alt) for s in self.sources)
            self.sources = []

    def handle_endtag(self, tag):
        if tag == "picture":
            self.images.extend((s, "") for s in self.sources)
            self.sources = []


def strip_fences(text):
    out, fence = [], None
    for line in text.splitlines():
        s = line.lstrip()
        if fence is None and (s.startswith(BT * 3) or s.startswith("~~~")):
            fence = s[:3]
            continue
        if fence is not None:
            if s.startswith(fence):
                fence = None
            continue
        out.append(line)
    return "\n".join(out)


def readme_images(text):
    p = Images()
    p.feed(text)
    images = list(p.images)
    for m in re.finditer(r"!\[([^\]]*)\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)", strip_fences(text)):
        images.append((m.group(2), m.group(1).strip()))
    return [(s[2:] if s.startswith("./") else s, a) for s, a in images]


def branding(path):
    name = PurePosixPath(path).name.lower()
    return name.startswith("logo") or name.startswith("social-preview")


def category(path):
    name = PurePosixPath(path).name.lower().replace("_", "-")
    if "dashboard" in name:
        return "dashboard"
    if "blood-vs-rust" in name or "rust-vs-blood" in name:
        return "blood_vs_rust"
    if "rust-vs-python" in name or "python-vs-rust" in name:
        return "rust_vs_python"
    if "measured-results" in name or "measurements" in name:
        return "measured_results"
    return "docs"


def normalize(s):
    s = s.replace("**", "").replace(BT, "").replace("×", "x")
    s = re.sub(r"\s*/\s*", "/", s)
    return " ".join(s.split()).lower()


def keel_versions(text):
    """Keelstate version mentions, excluding dependencies and historical comparisons."""
    out = []
    pattern = re.compile(r"(?<![\w.])(?:v(\d+\.\d+\.\d+(?:-[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)?)|(?<=released )(\d+\.\d+\.\d+)|(?<=ready )(\d+\.\d+\.\d+)|(?<=Keelstate )(\d+\.\d+\.\d+))")
    clean = text.replace(BT, "")
    for m in pattern.finditer(clean):
        value = next(g for g in m.groups() if g)
        before = clean[max(0, m.start() - 24):m.start()]
        if re.search(r"(?:ZeroFS|Python|Clang)\s+$", before, re.I):
            continue
        if re.search(r"Blood\s+$", before, re.I) and value.startswith("0.0."):
            continue
        if re.search(r"(?:since|previous(?:ly)?|from|was|formerly)\s+$", before, re.I):
            continue
        out.append("v" + value)
    return out


def tables(text):
    result, current = [], []
    for line in text.splitlines() + [""]:
        s = line.strip()
        if s.startswith("|") and s.endswith("|"):
            cells = [c.strip() for c in re.split(r"(?<!\\)\|", s[1:-1])]
            if all(re.fullmatch(r":?-{3,}:?", c.replace(" ", "")) for c in cells):
                continue
            current.append(cells)
        elif current:
            result.append(current)
            current = []
    return result


UNITS = r"MiB|GiB|KiB|MB|GB|KB|ms|s|x|×"
NUM = r"\d+(?:,\d{3})*(?:\.\d+)?"


def quantities(text):
    out = set()

    def add(n, u):
        out.add((float(n.replace(",", "")), u.replace("×", "x")))

    for m in re.finditer(r"(?<![\w.])(" + NUM + r")\s*(" + UNITS + r")(?![\w])", text):
        add(m.group(1), m.group(2))
    for m in re.finditer(r"(?<![\w.])(" + NUM + r")\s*[–-]\s*" + NUM + r"\s*(" + UNITS + r")(?![\w])", text):
        add(m.group(1), m.group(2))
    return out


class Repo:
    def __init__(self, root, fetch=None):
        self.root = Path(root).resolve()
        self.cache = {}
        self.fetch = fetch or self._fetch

    @staticmethod
    def _fetch(url):
        last = None
        for attempt in range(3):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "keelstate-docs-check"})
                with urllib.request.urlopen(req, timeout=20) as r:
                    return r.read()
            except Exception as e:
                last = e
                if attempt < 2:
                    time.sleep(attempt + 1)
        raise CheckError(f"cannot fetch {url}: {last}")

    def data(self, path):
        if path in self.cache:
            return self.cache[path]
        m = RAW.fullmatch(path)
        if m:
            safe_relative(m.group(3))
            data = self.fetch(path)
        else:
            safe_relative(path)
            p = self.root / path
            if p.is_symlink() or not p.resolve().is_relative_to(self.root):
                raise CheckError(f"unsupported symlink or external path: {path}")
            if not p.is_file():
                raise CheckError(f"missing file: {path}")
            data = p.read_bytes()
        self.cache[path] = data
        return data

    def text(self, path):
        return self.data(path).decode("utf-8")

    def hash(self, path):
        return hashlib.sha256(self.data(path)).hexdigest()

    def inventory(self):
        inv = {k: set() for k in ITEMS}
        readme = self.text("README.md")
        for p in sorted(self.root.glob("README*.md")):
            inv["readme"].add(p.relative_to(self.root).as_posix())

        shared = self.root / "docs/shared-readme"
        impl = "blood" if (self.root / "package.blood").exists() else (
            "rust" if (self.root / "Cargo.toml").exists() else "python")
        if shared.is_dir():
            for p in sorted(shared.rglob("*")):
                if p.is_file() and p.suffix in {".md", ".py", ".json"} and "__pycache__" not in p.parts:
                    inv["shared_readme"].add(p.relative_to(self.root).as_posix())
        else:
            base = "https://raw.githubusercontent.com/xgluko/keelstate/main/docs/shared-readme/"
            inv["shared_readme"].update({base + "template.md", base + f"impl/{impl}.md"})

        docs = self.root / "docs"
        for p in sorted(docs.rglob("*")) if docs.is_dir() else []:
            if not p.is_file() or "__pycache__" in p.parts:
                continue
            rel = p.relative_to(self.root).as_posix()
            if rel.startswith(REVIEW_DIR + "/"):
                continue
            suffix = p.suffix.lower()
            if suffix in IMAGE_EXT:
                if not branding(rel):
                    inv[category(rel)].add(rel)
                continue
            if rel.startswith("docs/shared-readme/") or suffix != ".md":
                continue
            low = p.name.lower()
            if low.startswith("known-issues") or low in {"rust-details.md", "blood-details.md", "troubleshooting.md"}:
                inv["known_issues"].add(rel)
            elif low.startswith("release-notes") or rel.startswith("docs/release-notes/"):
                inv["release_notes"].add(rel)
            else:
                inv["docs"].add(rel)

        for src0, _ in readme_images(readme):
            src = src0.split("#", 1)[0]
            if branding(src):
                continue
            remote = src.startswith(("http://", "https://"))
            if remote and not RAW.fullmatch(src):
                continue
            kind = category(src)
            inv[kind].add(src)
            base, _, ext = src.rpartition(".")
            if ext.lower() in {"svg", "png"}:
                for other_ext in ("svg", "png"):
                    other = base + "." + other_ext
                    if other != src and (remote or (self.root / other).is_file()):
                        inv[kind].add(other)

        inv["release_notes"].add("CHANGELOG.md")
        inv["rust_vs_python"].add("README.md")
        inv["blood_vs_rust"].add("README.md")
        if impl == "blood" and (self.root / "docs/blood-details.md").is_file():
            inv["blood_vs_rust"].add("docs/blood-details.md")
        for key in ("known_issues", "docs"):
            if not inv[key]:
                inv[key].add("README.md")
        for key in ("dashboard", "measured_results", "rust_vs_python"):
            if not any(PurePosixPath(p).suffix.lower() in IMAGE_EXT for p in inv[key]):
                raise CheckError(f"no infographic found for required item {key}")
        return {k: sorted(v) for k, v in inv.items()}

    def svg_parts(self, path):
        try:
            root = ET.fromstring(self.data(path))
        except ET.ParseError as e:
            raise CheckError(f"{path}: invalid SVG: {e}")
        visible, labels = [], []
        for e in root.iter():
            tag = e.tag.split("}")[-1]
            if e.get("aria-label"):
                labels.append(e.get("aria-label"))
            if tag == "text":
                visible.append(" ".join("".join(e.itertext()).split()))
            elif tag in {"title", "desc"}:
                labels.append(" ".join("".join(e.itertext()).split()))
        return visible, labels


def section(text, heading):
    m = re.search(r"(?im)^##\s+" + heading + r"[^\n]*\n", text)
    if not m:
        return ""
    rest = text[m.end():]
    end = re.search(r"(?m)^##\s+", rest)
    return rest[:end.start()] if end else rest


def dashboard_block(readme):
    start, end = "<!-- keelstate-dashboard:start -->", "<!-- keelstate-dashboard:end -->"
    if start in readme and end in readme:
        return readme.split(start, 1)[1].split(end, 1)[0]
    return ""


def contains(haystack, needle):
    needle, haystack = normalize(needle), normalize(haystack)
    return re.search(r"(?<![\w.,])" + re.escape(needle) + r"(?![\w]|\.\d)", haystack) is not None


def check_dashboard(repo, inv, readme, errors):
    block = dashboard_block(readme)
    if not block:
        errors.append("README.md: dashboard block is missing")
        return
    ts = tables(block)
    numeric_tables = [t for t in ts if len(t) > 1 and t[0] and normalize(t[0][0]) in {"implementation", "metric"}]
    for path in inv["dashboard"]:
        if not path.endswith(".svg"):
            continue
        visible, _ = repo.svg_parts(path)
        joined = " | ".join(visible)
        for t in numeric_tables:
            header = t[0]
            for row in t[1:]:
                for i, cell in enumerate(row[1:], 1):
                    c = normalize(cell)
                    if not re.search(r"\d", c):
                        continue
                    partial = re.fullmatch(r"(\d+/\d+)\s*\(\+(\d+)\s+partial\)", c)
                    if partial:
                        ok = contains(joined, partial.group(1)) and contains(joined, partial.group(2) + " partial")
                    else:
                        ok = contains(joined, c)
                    if not ok:
                        col = header[i] if i < len(header) else str(i)
                        errors.append(f"{path}: README dashboard value {cell!r} ({row[0]}, {col}) not found")

            if normalize(header[0]) == "metric":
                if "-mobile" in path:
                    # Mobile dashboard may render the same metrics as individual cards.
                    continue
                for idx, label in enumerate(visible):
                    for row in t[1:]:
                        if normalize(label) != normalize(row[0]):
                            continue
                        following = visible[idx + 1:idx + len(row)]
                        if len(following) == len(row) - 1:
                            for col, cell, actual in zip(header[1:], row[1:], following):
                                if re.search(r"\d", cell) and normalize(cell) != normalize(actual):
                                    errors.append(f"{path}: {row[0]} / {col}: README has {cell!r}, SVG has {actual!r}")
            else:
                names = [normalize(r[0]) for r in t[1:]]
                positions = {}
                for idx, label in enumerate(visible):
                    if normalize(label) in names and normalize(label) not in positions:
                        positions[normalize(label)] = idx
                ordered = sorted(positions.values())
                for row in t[1:]:
                    name = normalize(row[0])
                    if name not in positions:
                        errors.append(f"{path}: implementation {row[0]!r} from README is missing")
                        continue
                    start = positions[name]
                    later = [p for p in ordered if p > start]
                    segment = " | ".join(visible[start:later[0] if later else len(visible)])
                    for col, cell in zip(header[1:], row[1:]):
                        if normalize(col) not in {"startup", "tests", "working features", "json errors"}:
                            continue
                        c = normalize(cell)
                        partial = re.fullmatch(r"(\d+/\d+)\s*\(\+(\d+)\s+partial\)", c)
                        value = partial.group(1) if partial else c
                        if re.search(r"\d", c) and not contains(segment, value):
                            errors.append(f"{path}: {row[0]} / {col}: {cell!r} does not match this implementation in the SVG")


def measurement_values(value):
    if isinstance(value, str):
        return [value] if value else []
    if isinstance(value, dict) and value:
        return list(value.values())
    return []


def consistency(repo, inv=None, record=None):
    errors = []
    inv = inv or repo.inventory()
    readme = repo.text("README.md")
    baseline = None
    m = re.search(r"(?im)^Figures are for\s+(.+)$", readme)
    if m:
        vs = keel_versions(m.group(1))
        if vs:
            baseline = vs[0]

    expected = {}
    for key in MEASURED:
        vals = measurement_values(record.get("items", {}).get(key, {}).get("measured_version")) if record else []
        vals = [v for v in vals if isinstance(v, str) and v]
        if vals:
            expected[key] = set(vals)
        elif baseline:
            expected[key] = {baseline}

    for key in ITEMS:
        for path in inv[key]:
            if PurePosixPath(path).suffix.lower() not in IMAGE_EXT:
                continue
            try:
                data = repo.data(path)
                labels = []
                if path.lower().endswith(".svg"):
                    visible, meta = repo.svg_parts(path)
                    labels = visible + meta
                elif path.lower().endswith(".png") and not data.startswith(b"\x89PNG\r\n\x1a\n"):
                    errors.append(f"{path}: invalid PNG")
                allowed = expected.get(key)
                if allowed:
                    for label in labels:
                        for v in keel_versions(label):
                            if v not in allowed:
                                errors.append(f"{path}: version {v} disagrees with measurement version {', '.join(sorted(allowed))}: {label[:160]}")
            except (CheckError, UnicodeDecodeError) as e:
                errors.append(str(e))

    for src0, alt in readme_images(readme):
        src = src0.split("#", 1)[0]
        if branding(src):
            continue
        if src.startswith(("http://", "https://")) and not RAW.fullmatch(src):
            continue
        if not alt:
            errors.append(f"README.md: image {src} has no alt text")
            continue
        key = category(src)
        allowed = expected.get(key)
        if allowed:
            for v in keel_versions(alt):
                if v not in allowed:
                    errors.append(f"README.md: alt text for {src} has version {v}; expected {', '.join(sorted(allowed))}")
        svg = src if src.endswith(".svg") else src.rsplit(".", 1)[0] + ".svg"
        if key in MEASURED and svg in inv[key]:
            try:
                visible, meta = repo.svg_parts(svg)
            except CheckError:
                continue
            have = quantities(" | ".join(visible + meta))
            for number, unit in sorted(quantities(alt) - have):
                errors.append(f"README.md: alt text for {src} contains {number:g} {unit}, which is not in {svg}")

    try:
        check_dashboard(repo, inv, readme, errors)
    except (CheckError, UnicodeDecodeError) as e:
        errors.append(str(e))

    sections = {
        "measured_results": section(readme, "Measured results"),
        "rust_vs_python": section(readme, r"(?:Speed:\s*)?Rust vs Python"),
        "blood_vs_rust": section(readme, r"(?:Speed:\s*)?Blood vs Rust"),
    }
    for key, body in sections.items():
        svgs = [p for p in inv[key] if p.endswith(".svg")]
        if not body or not svgs:
            continue
        found = set()
        for p in svgs:
            try:
                visible, _ = repo.svg_parts(p)
                found |= quantities(" | ".join(visible))
            except CheckError:
                pass
        prose = re.sub(r"(?s)<picture>.*?</picture>", "", body)
        prose = re.sub(r"<img\b[^>]*>", "", prose)
        prose = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", prose)
        documented = quantities(prose)
        if key == "measured_results":
            documented |= quantities(dashboard_block(readme))
            missing = found - documented
            source = "measured-results infographic"
            target = "README figures"
        else:
            missing = documented - found
            source = "README comparison"
            target = f"{key} infographic"
        for number, unit in sorted(missing):
            errors.append(f"{source} contains {number:g} {unit}, which is not in {target}")
    return list(dict.fromkeys(errors))


def load_json(path):
    def pairs(items):
        out = {}
        for k, v in items:
            if k in out:
                raise CheckError(f"{path}: duplicate JSON key {k!r}")
            out[k] = v
        return out
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=pairs)
    except FileNotFoundError:
        raise CheckError(f"missing release review record: {path}")
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise CheckError(f"{path}: invalid JSON: {e}")


def record_path(repo, version):
    parse_version(version)
    return repo.root / REVIEW_DIR / f"{version}.json"


def validate_record(record, version, repo=None, inv=None):
    errors = []
    if not isinstance(record, dict):
        return [f"{version}: review record must be a JSON object"]
    if record.get("schema_version") != 1:
        errors.append(f"{version}: schema_version must be 1")
    if record.get("version") != version:
        errors.append(f"{version}: record is for {record.get('version')!r}, not the exact release version")
    try:
        date = record.get("reviewed_on")
        if not isinstance(date, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
            raise ValueError()
        datetime.date.fromisoformat(date)
    except ValueError:
        errors.append(f"{version}: reviewed_on must be a date YYYY-MM-DD")
    items = record.get("items")
    if not isinstance(items, dict):
        return errors + [f"{version}: items must be an object"]
    for key in sorted(set(ITEMS) - set(items)):
        errors.append(f"{version}: missing required item {key}")
    for key in sorted(set(items) - set(ITEMS)):
        errors.append(f"{version}: unknown item {key}")
    for key in ITEMS:
        if key not in items:
            continue
        item = items[key]
        prefix = f"{version}: {key}"
        if not isinstance(item, dict):
            errors.append(f"{prefix}: must be an object")
            continue
        if item.get("status") not in STATUSES:
            errors.append(f"{prefix}: status must be updated or rechecked-unchanged")
        files = item.get("files")
        if not isinstance(files, dict) or not files:
            errors.append(f"{prefix}: files must map reviewed files to SHA-256 hashes")
            files = {}
        for path, digest in files.items():
            if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
                errors.append(f"{prefix}: invalid SHA-256 for {path}")
        if inv is not None:
            current, recorded = set(inv[key]), set(files)
            for path in sorted(current - recorded):
                errors.append(f"{prefix}: file not reviewed: {path}")
            for path in sorted(recorded - current):
                errors.append(f"{prefix}: unexpected or removed file: {path}")
            for path in sorted(current & recorded):
                try:
                    if repo.hash(path) != files[path]:
                        errors.append(f"{prefix}: {path} changed after review; recheck it and update the record")
                except CheckError as e:
                    errors.append(f"{prefix}: {e}")
        if key in MEASURED:
            vals = measurement_values(item.get("measured_version"))
            if not vals:
                errors.append(f"{prefix}: measured_version is required")
            different = False
            for v in vals:
                try:
                    core, pre = parse_version(v)
                    target, tpre = parse_version(version)
                    if core > target or (core == target and tpre is None and pre is not None):
                        errors.append(f"{prefix}: measured version {v} is newer than release {version}")
                    if v != version:
                        different = True
                except CheckError as e:
                    errors.append(f"{prefix}: {e}")
            if different and not (isinstance(item.get("note"), str) and item["note"].strip()):
                errors.append(f"{prefix}: measurements are from another version; add a note explaining why they remain valid")
        if "note" in item and not isinstance(item["note"], str):
            errors.append(f"{prefix}: note must be a string")
    return errors


def report(errors, success):
    errors = list(dict.fromkeys(errors))
    for e in errors:
        print(f"error: {e}", file=sys.stderr)
    if errors:
        return 1
    print(success)
    return 0


def ci(repo):
    errors = consistency(repo)
    directory = repo.root / REVIEW_DIR
    for path in sorted(directory.iterdir()) if directory.is_dir() else []:
        if path.name == "README.md" or path.is_dir():
            continue
        try:
            if path.suffix != ".json":
                raise CheckError(f"{path.name}: unexpected file in {REVIEW_DIR}")
            version = path.stem
            parse_version(version)
            record = load_json(path)
            # Historical records are snapshots; only the release gate compares
            # current hashes, so ordinary changes do not require a new sign-off.
            if not isinstance(record, dict) or record.get("version") != version or not isinstance(record.get("items"), dict):
                errors.append(f"{path.relative_to(repo.root)}: malformed review record or version mismatch")
            elif record.get("reviewed_on") not in (None, ""):
                errors.extend(validate_record(record, version))
        except CheckError as e:
            errors.append(str(e))
    return report(errors, "Documentation consistency check passed.")


def release(repo, version):
    parse_version(version)
    if version in LEGACY:
        print(f"{version} predates the documentation review gate; no sign-off record required.")
        return 0
    record = load_json(record_path(repo, version))
    inv = repo.inventory()
    errors = validate_record(record, version, repo, inv)
    usable = isinstance(record, dict) and isinstance(record.get("items"), dict) and all(
        isinstance(v, dict) for v in record["items"].values())
    errors.extend(consistency(repo, inv, record if usable else None))
    notes = "\n".join(repo.text(p) for p in inv["release_notes"])
    bare = re.escape(version[1:])
    heading = re.search(r"(?im)^#{1,6}\s+.*(?<![\w.])v?" + bare + r"(?![\w+-]|\.\d)", notes)
    separate = any(PurePosixPath(p).stem in {version, f"release-notes-{version}"} for p in inv["release_notes"])
    if not heading and not separate:
        errors.append(f"{version}: release notes have no heading for this version in CHANGELOG.md")
    return report(errors, f"Documentation review for {version} is complete.")


def write_record(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def init(repo, version):
    path = record_path(repo, version)
    if path.exists():
        raise CheckError(f"{path} already exists; use refresh to update its file hashes")
    record = {"schema_version": 1, "version": version, "reviewed_on": "", "items": {}}
    for key, files in repo.inventory().items():
        item = {"status": "pending"}
        if key in MEASURED:
            item["measured_version"] = ""
        item["note"] = ""
        item["files"] = {p: repo.hash(p) for p in files}
        record["items"][key] = item
    write_record(path, record)
    print(f"Created {path.relative_to(repo.root)}. Review every item before committing this record.")
    return 0


def refresh(repo, version):
    path = record_path(repo, version)
    record = load_json(path)
    if not isinstance(record, dict) or record.get("version") != version or not isinstance(record.get("items"), dict):
        raise CheckError(f"{path}: malformed review record")
    changed = []
    for key, files in repo.inventory().items():
        hashes = {p: repo.hash(p) for p in files}
        item = record["items"].get(key)
        if not isinstance(item, dict):
            item = {"status": "pending", "note": ""}
            if key in MEASURED:
                item["measured_version"] = ""
            record["items"][key] = item
        if item.get("files") != hashes:
            item["files"] = hashes
            item["status"] = "pending"
            record["reviewed_on"] = ""
            changed.append(key)
    write_record(path, record)
    print("Reset changed items to pending: " + ", ".join(changed) if changed else "No file changes.")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", default=str(Path(__file__).resolve().parents[1]))
    ap.add_argument("command", choices=("ci", "init", "refresh", "release"))
    ap.add_argument("version", nargs="?")
    args = ap.parse_args(argv)
    try:
        repo = Repo(args.root)
        if args.command == "ci":
            if args.version:
                raise CheckError("ci does not take a version")
            return ci(repo)
        if not args.version:
            raise CheckError(f"{args.command} requires an exact version")
        return {"init": init, "refresh": refresh, "release": release}[args.command](repo, args.version)
    except (CheckError, OSError, UnicodeDecodeError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
