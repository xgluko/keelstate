#!/usr/bin/env python3
"""Render a Keelstate README from the shared source in docs/shared-readme/.

Usage:
  python3 docs/shared-readme/generate.py --impl python --repo .            # write REPO/README.md
  python3 docs/shared-readme/generate.py --impl rust --repo ../keelstate-rs --check
  python3 docs/shared-readme/generate.py --impl blood --repo ../keelstate-blood --copy-assets

The existing dashboard block (between the keelstate-dashboard markers) in the target
README is kept byte for byte. Implementations: python, rust, verus, blood, rattle, bend.
"""
import argparse, re, shutil, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
START = "<!-- keelstate-dashboard:start -->"
END = "<!-- keelstate-dashboard:end -->"
PY_BLOB = "https://github.com/xgluko/keelstate/blob/main/"
RAW = "https://raw.githubusercontent.com/xgluko/keelstate/main/"
IMPLS = {
    "python": dict(suffix="", heading="Python implementation"),
    "rust": dict(suffix=" (Rust)", heading="Rust implementation"),
    "verus": dict(suffix=" (Rust + Verus)", heading="Rust + Verus implementation"),
    "blood": dict(suffix=" (Blood)", heading="Blood implementation"),
    "rattle": dict(suffix=" (Rattle model)", heading="Rattle model"),
    "bend": dict(suffix=" (Bend 2 hybrid)", heading="Bend 2 hybrid"),
}
BADGES = {
    "python": "[![CI](https://github.com/xgluko/keelstate/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/xgluko/keelstate/actions/workflows/ci.yml) [![Latest release](https://img.shields.io/github/v/release/xgluko/keelstate)](https://github.com/xgluko/keelstate/releases/latest) [![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)",
    "rust": "[![CI](https://github.com/xgluko/keelstate-rs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/xgluko/keelstate-rs/actions/workflows/ci.yml) [![Latest release](https://img.shields.io/github/v/release/xgluko/keelstate-rs)](https://github.com/xgluko/keelstate-rs/releases/latest) [![Rust](https://img.shields.io/badge/rust-stable-orange.svg)](https://www.rust-lang.org/) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)",
    "blood": "[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)",
}
ASSETS = ["measured-results.png", "measured-results-mobile.png", "measured-results.svg", "measured-results-mobile.svg",
          "rust-vs-python.png", "rust-vs-python-mobile.png", "rust-vs-python.svg", "rust-vs-python-mobile.svg"]

BLOOD_ASSETS = ["blood-vs-rust.png", "blood-vs-rust-mobile.png", "blood-vs-rust.svg", "blood-vs-rust-mobile.svg"]
CONDITIONAL = re.compile(r"<!-- if:blood -->\n(.*?)<!-- else -->\n(.*?)<!-- endif -->\n\n?", re.S)

def dashboard_block(readme_text):
    m = re.search(re.escape(START) + r".*?" + re.escape(END), readme_text, re.S)
    return m.group(0) if m else ""

def render(impl, repo, shared_images=False):
    t = (HERE / "template.md").read_text(encoding="utf-8")
    t = CONDITIONAL.sub(lambda m: m.group(1) if impl == "blood" else m.group(2), t)
    block = (HERE / "impl" / f"{impl}.md").read_text(encoding="utf-8").strip()
    readme = repo / "README.md"
    old = readme.read_text(encoding="utf-8") if readme.exists() else ""
    dash = dashboard_block(old)
    is_py = impl == "python"
    py = "" if is_py else PY_BLOB
    self_ = ""
    if is_py:
        asset = "docs/shared-readme/assets/"
    elif shared_images:
        asset = RAW + "docs/shared-readme/assets/"
    else:
        asset = "docs/assets/"
    out = (t.replace("{{TITLE_SUFFIX}}", IMPLS[impl]["suffix"])
            .replace("{{IMPL_HEADING}}", IMPLS[impl]["heading"])
            .replace("{{BADGES}}", BADGES.get(impl, BADGES["blood"]))
            .replace("{{DASHBOARD}}", dash)
            .replace("{{IMPL_BLOCK}}", block)
            .replace("{{PY}}", py)
            .replace("{{SELF}}", self_))
    lic = "LICENSE" if (repo / "LICENSE").exists() else PY_BLOB + "LICENSE"
    out = out.replace("](LICENSE)", "](" + lic + ")")
    out = (out
            .replace("{{ASSET}}", asset))
    out = re.sub(r"\n{3,}", "\n\n", out)
    if not dash:
        out = out.replace("\n\n\n", "\n\n")
    return out

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--impl", required=True, choices=sorted(IMPLS))
    ap.add_argument("--repo", required=True, type=Path)
    ap.add_argument("--check", action="store_true", help="exit 1 if README.md differs from the rendered output")
    ap.add_argument("--copy-assets", action="store_true", help="copy shared images into REPO/docs/assets (non-Python repos)")
    ap.add_argument("--shared-images", action="store_true", help="reference images hosted in xgluko/keelstate instead of local copies")
    a = ap.parse_args()
    repo = a.repo.resolve()
    new = render(a.impl, repo, a.shared_images)
    readme = repo / "README.md"
    if a.check:
        old = readme.read_text(encoding="utf-8") if readme.exists() else ""
        if old != new:
            print(f"{readme}: differs from generated README", file=sys.stderr); sys.exit(1)
        print(f"{readme}: up to date"); return
    readme.write_text(new, encoding="utf-8")
    if a.copy_assets and a.impl != "python" and not a.shared_images:
        dst = repo / "docs" / "assets"; dst.mkdir(parents=True, exist_ok=True)
        for n in ASSETS + (BLOOD_ASSETS if a.impl == "blood" else []):
            shutil.copy(HERE / "assets" / n, dst / n)
    print(f"wrote {readme}")

if __name__ == "__main__":
    main()
