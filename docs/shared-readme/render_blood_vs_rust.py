#!/usr/bin/env python3
"""Render the Blood vs Rust infographic from the shared dashboard in the Python README.

Usage: python3 docs/shared-readme/render_blood_vs_rust.py [OUTPUT_DIR]
Requires Pillow and Chrome or Chromium.
"""
import html, math, os, re, shutil, signal, subprocess, sys, tempfile, time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
OUT = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "assets"
LOGO = REPO / "docs" / "assets" / "logo.svg"
C = dict(dark="#083B35", dark2="#124C43", lime="#DDF6A4", mint="#64DDB7", green="#0D6B5C",
         bg="#FFFFFF", card="#F2F8F3", border="#CDE0D6", text="#0B302B", muted="#42655D",
         track="#E1ECE5", partial="#E7B94E", na="#526C65", loss="#624909", lossbg="#FCEFC7")
FONT = 'font-family="Inter,\'Segoe UI\',Helvetica,Arial,sans-serif"'

def dashboard():
    s = (REPO / "README.md").read_text(encoding="utf-8")
    m = re.search(r"<!-- keelstate-dashboard:start -->(.*?)<!-- keelstate-dashboard:end -->", s, re.S)
    if not m:
        raise SystemExit("dashboard block not found")
    rows = [[c.strip() for c in line.strip().strip("|").split("|")] for line in m.group(1).splitlines() if line.startswith("|")]
    out = {"blood": {}, "rust": {}}
    mode = None
    head = []
    for r in rows:
        if r[0] in ("Implementation", "Metric"):
            mode, head = r[0], r
            continue
        for lang in ("blood", "rust"):
            name = lang.capitalize()
            if mode == "Implementation" and r[0] == name:
                out[lang].update(dict(zip(head[1:], r[1:])))
            elif mode == "Metric" and not set(r[0]) <= set("-: "):
                out[lang][r[0]] = r[head.index(name)]
    return out

D = dashboard()
B, R = D["blood"], D["rust"]

def font(size, bold=False):
    from PIL import ImageFont
    p = "/usr/share/fonts/truetype/sand-box/google/Inter/Inter-VariableFont_opsz,wght.ttf"
    if os.path.exists(p):
        f = ImageFont.truetype(p, size)
    else:
        try:
            q = subprocess.check_output(["fc-match", "-f", "%{file}", "Inter:bold" if bold else "Inter"], text=True).strip()
            if not q:
                raise RuntimeError()
            f = ImageFont.truetype(q, size)
        except Exception:
            return None
    if bold and os.path.exists(p):
        try: f.set_variation_by_axes([32, 700])
        except Exception: pass
    return f

def width(s, size, bold=False):
    f = font(100, bold)
    if f is None:
        return len(str(s)) * size * 0.56
    return f.getlength(str(s)) * size / 100 * (1.04 if bold else 1.0)

def wrap(s, size, maxw, bold=False):
    lines, cur = [], ""
    for w in str(s).split():
        t = (cur + " " + w).strip()
        if width(t, size, bold) <= maxw or not cur:
            cur = t
        else:
            lines.append(cur); cur = w
    if cur: lines.append(cur)
    return lines

def text(x, y, s, size=15, fill=None, weight=400, anchor="start"):
    s = str(s)
    left = x - (width(s, size, weight >= 600) if anchor == "end" else 0)
    right = left + width(s, size, weight >= 600)
    if left < -1 or right > CANVAS[0] + 1:
        raise RuntimeError(f"text outside canvas: {s!r} ({left:.1f}, {right:.1f})")
    return (f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size:.1f}" fill="{fill or C["text"]}" '
            f'font-weight="{weight}" text-anchor="{anchor}" {FONT}>{html.escape(s, quote=True)}</text>')

def rect(x, y, w, h, fill, rx=0, stroke=None, sw=1):
    return (f'<rect x="{x:.1f}" y="{y:.1f}" width="{max(0,w):.1f}" height="{h:.1f}" rx="{rx}" fill="{fill}"'
            + (f' stroke="{stroke}" stroke-width="{sw}"' if stroke else "") + "/>")

def logo(x, y, size):
    s = LOGO.read_text(encoding="utf-8")
    inner = re.sub(r'^.*?<svg[^>]*>|</svg>\s*$', '', s, flags=re.S)
    return f'<g transform="translate({x},{y}) scale({size/1024:.5f})">{inner}</g>'

def num(s):
    return float(s.split()[0])

def ratio(metric):
    b, r = num(B[metric]), num(R[metric])
    return max(b, r) / min(b, r)

def verdict(metric, better):
    b, r = num(B[metric]), num(R[metric])
    if b == r:
        return "Equal"
    return f"{'Blood' if b < r else 'Rust'} {ratio(metric):.1f}× {better}"

def features(d):
    m = re.fullmatch(r"(\d+)/(\d+)(?: \(\+(\d+) partial\))?", d["Working features"])
    if not m:
        raise SystemExit("unexpected feature value: " + d["Working features"])
    return int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)

# The source of this comparison is the published dashboard. Fail rather than silently
# rendering a chart whose section headings contradict a later refresh.
bf, bt, bp = features(B)
rf, rt, rp = features(R)
assert bt == rt
METRICS = [
    ("Startup", "Startup (--help)", "faster"),
    ("List snapshots", "List snapshots", "faster"),
    ("Peak memory", "Peak memory (restore)", "less"),
    ("Download size", "Download size", "smaller"),
    ("Restore snapshots", "Restore snapshots", "faster"),
]
lower = lambda key: "Blood" if num(B[key]) < num(R[key]) else "Rust" if num(B[key]) > num(R[key]) else "Equal"
for key, _, _ in METRICS:
    print(f"{key}: Blood {B[key]}, Rust {R[key]} -> {lower(key)}, {ratio(key):.2f}x")

def metric_row(key, name, better):
    b, r = num(B[key]), num(R[key]); mx = max(b, r)
    win = lower(key)
    return dict(name=name, win=win, verdict=verdict(key, better),
                b=(B[key], b / mx, 0), r=(R[key], r / mx, 0))

CANVAS = [1100]
def render(mobile=False):
    w = 480 if mobile else 1100
    CANVAS[0] = w
    pad = 16 if mobile else 28
    p = []
    if mobile:
        p += [rect(0, 0, w, 112, C["dark"]), logo(10, 14, 84),
              text(104, 48, "Blood vs Rust", 30, C["lime"], 750),
              text(104, 80, "Blood 0.1.3-dev · Rust 0.1.3", 16, "#FFFFFF")]
        y = 112 + 16
    else:
        p += [rect(0, 0, w, 104, C["dark"]), logo(22, 17, 70),
              text(104, 46, "Blood vs Rust", 32, C["lime"], 750),
              text(104, 75, "Blood 0.1.3-dev compared with Rust 0.1.3 · the shared dashboard's measurements", 17, "#FFFFFF"),
              text(w - 28, 45, "2 Jan 2027", 14, C["mint"], 500, "end")]
        y = 104 + 24

    cards = [
        (f"{ratio('Startup'):.1f}×", "Faster startup in Blood", f"{B['Startup']} vs {R['Startup']}", lower("Startup")),
        (f"{ratio('Download size'):.1f}×", "Smaller binary in Blood", f"{B['Download size']} vs {R['Download size']}", lower("Download size")),
        (f"{ratio('Restore snapshots'):.1f}×", "Faster restore in Rust", f"Rust {R['Restore snapshots']} vs {B['Restore snapshots']}", lower("Restore snapshots")),
        (f"{rf}/{rt} vs {bf}/{bt}", "Features: Rust vs Blood", f"Blood: +{bp} partial features", "Rust"),
    ]
    cols = 2 if mobile else 4
    gap = 12
    cw = (w - 2 * pad - (cols - 1) * gap) / cols
    ch = 136 if mobile else 136
    for i, (big, lab, sub, win) in enumerate(cards):
        x = pad + (i % cols) * (cw + gap)
        yy = y + (i // cols) * (ch + gap)
        col = C["green"] if win == "Blood" else C["loss"]
        accent = C["green"] if win == "Blood" else C["partial"]
        p += [rect(x, yy, cw, ch, C["card"], 12, C["border"]), rect(x, yy, 6, ch, accent, 3)]
        size = 38 if not mobile else 34
        while width(big, size, True) > cw - 30:
            size -= 1
        p.append(text(x + 18, yy + 44, big, size, col, 800))
        ls = 16
        while width(lab, ls, True) > cw - 30 and ls > 12:
            ls -= 0.5
        p.append(text(x + 18, yy + 78, lab, ls, C["text"], 700))
        ss = 14
        while width(sub, ss) > cw - 30 and ss > 11:
            ss -= 0.5
        p.append(text(x + 18, yy + 108, sub, ss, C["muted"]))
    y += ((len(cards) + cols - 1) // cols) * (ch + gap) + 6

    # Legend
    p += [rect(pad, y, 16, 14, C["green"], 3), text(pad + 23, y + 13, "Blood", 16, C["text"], 600),
          rect(pad + 100, y, 16, 14, C["na"], 3), text(pad + 123, y + 13, "Rust", 16, C["text"], 600),
          rect(pad + 190, y, 16, 14, C["partial"], 3), text(pad + 213, y + 13, "Partial features", 16, C["text"], 600)]
    y += 30

    rows = {key: metric_row(key, name, better) for key, name, better in METRICS}
    feat = dict(name="Working features", win="Rust" if rf > bf else "Blood" if bf > rf else "Equal",
                verdict=f"{rf}/{rt} in Rust" if rf >= bf else f"{bf}/{bt} in Blood",
                b=(f"{bf}/{bt}" + (f" + {bp} partial" if bp else ""), bf / bt, bp / bt),
                r=(f"{rf}/{rt}" + (f" + {rp} partial" if rp else ""), rf / rt, rp / rt))
    bc, rc = B["Encryption libraries"], R["Encryption libraries"]
    crypto = dict(name="Encryption libraries", win="Rust" if rc == "Audited libs" and bc != rc else "Blood",
                  verdict="Rust: audited" if rc == "Audited libs" and bc != rc else "See values",
                  b=(bc, None, 0), r=(rc, None, 0))
    allrows = [rows[k] for k, _, _ in METRICS] + [feat, crypto]

    def section(title):
        nonlocal y
        p.append(rect(pad, y, w - 2*pad, 40, C["dark2"], 8))
        p.append(text(pad + 16, y + 26, title, 17, "#FFFFFF", 700))
        y += 40

    for win, title in [("Blood", "WHERE BLOOD IS AHEAD"), ("Rust", "WHERE RUST IS AHEAD"), ("Equal", "EQUAL")]:
        group = [r for r in allrows if r["win"] == win]
        if not group:
            continue
        section(title)
        for j, row in enumerate(group):
            col = C["green"] if win == "Blood" else C["loss"]
            rh = 140 if mobile else 76
            p.append(rect(pad, y, w - 2*pad, rh, C["card"] if j % 2 == 0 else "#FFFFFF"))
            if mobile:
                p.append(text(pad + 14, y + 27, row["name"], 19, C["text"], 700))
                p.append(text(pad + 14, y + 50, row["verdict"], 17, col, 800))
                bx = pad + 14
                line1, line2 = 77, 115
            else:
                p.append(text(pad + 16, y + 44, row["name"], 17, C["text"], 600))
                p.append(text(w - pad - 16, y + 44, row["verdict"], 18, col, 800, "end"))
                bx = pad + 245
                line1, line2 = 30, 59
            for idx, (who, data) in enumerate([("Blood", row["b"]), ("Rust", row["r"])]):
                label, frac, partial = data
                by = y + (line1 if idx == 0 else line2)
                barcol = C["green"] if who == "Blood" else C["na"]
                tcol = C["green"] if who == "Blood" else C["muted"]
                p.append(text(bx, by, who, 16, tcol, 700 if who == "Blood" else 500))
                barx = bx + 64
                if mobile:
                    bw = w - pad - 14 - barx - 158
                else:
                    bw = 310
                if frac is None:
                    value = label
                    p.append(text(barx, by, value, 16, tcol, 600))
                else:
                    hh = 15
                    p.append(rect(barx, by - 12, bw, hh, C["track"], 3))
                    p.append(rect(barx, by - 12, bw * frac, hh, barcol, 3))
                    if partial:
                        p.append(rect(barx + bw * frac, by - 12, bw * partial, hh, C["partial"]))
                    p.append(text(barx + bw + 10, by, label, 16, tcol, 700 if who == "Blood" else 500))
            y += rh
        p.append(f'<line x1="{pad}" y1="{y}" x2="{w-pad}" y2="{y}" stroke="{C["border"]}"/>')
        y += 18
    y -= 6

    footer = [
        "Time, memory and size: lower is better. Each metric is scaled separately.",
        "Median times from one dashboard run, 2 Jan 2027; local S3, 303 files (about 9.3 MB).",
        "Blood is a partial port: its smaller binary does fewer things. Pre-alpha, unaudited crypto; not for production.",
    ]
    for f in footer:
        for ln in wrap(f, 15 if mobile else 14, w - 2*pad):
            p.append(text(pad, y + 8, ln, 15 if mobile else 14, C["muted"]))
            y += 21 if mobile else 19
    h = y + 14
    label = (f"Blood vs Rust: startup {B['Startup']} vs {R['Startup']}; list snapshots {B['List snapshots']} vs {R['List snapshots']}; "
             f"restore snapshots {B['Restore snapshots']} vs {R['Restore snapshots']}; peak memory {B['Peak memory']} vs {R['Peak memory']}; "
             f"download size {B['Download size']} vs {R['Download size']}; working features {B['Working features']} vs {R['Working features']}; "
             f"encryption libraries {bc} vs {rc}.")
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" role="img" aria-label="{html.escape(label, quote=True)}">\n'
            + rect(0, 0, w, h, C["bg"]) + "\n" + "\n".join(p) + "\n</svg>\n"), w, h

def to_png(svg, png, w, h, scale=2):
    chrome = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
    if not chrome:
        raise SystemExit("Chrome or Chromium is required")
    if os.path.exists(png):
        os.unlink(png)
    with tempfile.TemporaryDirectory(prefix="ks-render-", ignore_cleanup_errors=True):
        proc = subprocess.Popen([chrome, "--headless=new", "--no-sandbox", "--disable-gpu", "--hide-scrollbars",
                        f"--force-device-scale-factor={scale}", f"--window-size={int(w)},{int(math.ceil(h))}",
                        f"--screenshot={os.path.abspath(png)}", Path(svg).resolve().as_uri()],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        try:
            deadline = time.time() + 120
            while time.time() < deadline:
                if proc.poll() is not None:
                    break
                # Some Chrome wrappers do not exit after writing the screenshot.
                if os.path.exists(png) and Path(png).read_bytes().endswith(bytes.fromhex("49454e44ae426082")):
                    break
                time.sleep(0.5)
            else:
                raise RuntimeError(f"timed out rendering {png}")
            if proc.poll() not in (None, 0):
                raise RuntimeError(f"Chrome failed rendering {png}")
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
    from PIL import Image
    with Image.open(png) as im:
        if im.size != (int(w)*scale, int(math.ceil(h))*scale):
            raise RuntimeError(f"{png}: unexpected size {im.size}")
        im = im.convert("RGB")
        data = im.copy()
    data.save(png, optimize=True)

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for mobile in (False, True):
        s, w, h = render(mobile)
        base = OUT / ("blood-vs-rust" + ("-mobile" if mobile else ""))
        base.with_suffix(".svg").write_text(s, encoding="utf-8")
        if "--svg-only" not in sys.argv:
            to_png(base.with_suffix(".svg"), base.with_suffix(".png"), w, h)
        print(base, w, h)
