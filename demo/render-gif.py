#!/usr/bin/env python3
"""Render a terminal GIF from a typescript captured with `script`.

Usage:
  script -q -c "demo/takeover-failback-demo.sh" demo/demo.typescript
  demo/render-gif.py demo/demo.typescript demo/takeover-failback.gif [--fps 4] [--hold 3]

Timing comes from `script --timing` if a timing file is given as the third positional argument;
otherwise frames advance one line at a time. Requires Pillow; ffmpeg is not needed.
"""
import argparse, re, sys
from PIL import Image, ImageDraw, ImageFont

ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07|\r")
COLORS = {"31": (255, 110, 110), "32": (120, 220, 140), "33": (240, 210, 110), "36": (110, 200, 240)}
TOKEN = re.compile(r"\x1b\[([0-9;]*)m")

def parse_lines(raw: str):
    raw = raw.replace("\r\n", "\n").replace("\r", "")
    out = []
    for line in raw.split("\n"):
        line = re.sub(r"\x1b\][^\x07]*\x07", "", line)
        spans, pos, color, bold = [], 0, None, False
        for m in TOKEN.finditer(line):
            if m.start() > pos:
                spans.append((line[pos:m.start()], color, bold))
            codes = m.group(1).split(";") if m.group(1) else ["0"]
            for c in codes:
                if c in ("", "0"):
                    color, bold = None, False
                elif c == "1":
                    bold = True
                elif c == "2":
                    color = (140, 140, 150)
                elif c in COLORS:
                    color = COLORS[c]
            pos = m.end()
        spans.append((line[pos:], color, bold))
        spans = [(ANSI.sub("", t), c, b) for t, c, b in spans]
        out.append(spans)
    while out and not "".join(t for t, _, _ in out[-1]).strip():
        out.pop()
    return out

def font(size, bold=False):
    names = ("DejaVuSansMono-Bold.ttf", "LiberationMono-Bold.ttf") if bold else ("DejaVuSansMono.ttf", "LiberationMono-Regular.ttf")
    for n in names:
        try:
            return ImageFont.truetype("/usr/share/fonts/truetype/" + ("dejavu/" if n.startswith("DejaVu") else "liberation/") + n, size)
        except OSError:
            pass
    return ImageFont.load_default()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("typescript"); ap.add_argument("gif")
    ap.add_argument("--cols", type=int, default=0, help="terminal width in columns (default: fit the longest line)")
    ap.add_argument("--rows", type=int, default=0, help="terminal height in rows (default: fit all lines)")
    ap.add_argument("--font-size", type=int, default=18)
    ap.add_argument("--step", type=float, default=0.45, help="seconds per revealed line")
    ap.add_argument("--hold", type=float, default=4.0, help="seconds to hold the last frame")
    a = ap.parse_args()
    raw = open(a.typescript, encoding="utf-8", errors="replace").read()
    lines = [l for l in parse_lines(raw) if not "".join(t for t, _, _ in l).startswith(("Script started on ", "Script done on "))]
    f = font(a.font_size); fb = font(a.font_size, bold=True)
    cw = f.getlength("M"); lh = int(a.font_size * 1.4)
    longest = max((sum(len(t) for t, _, _ in l) for l in lines), default=80)
    cols = a.cols or longest + 1
    rows = a.rows or max(1, len(lines))
    W, H = int(cols * cw) + 32, rows * lh + 38 + 14
    frames, durations = [], []
    for n in range(1, len(lines) + 1):
        visible = lines[max(0, n - rows):n]
        img = Image.new("RGB", (W, H), (24, 25, 30))
        d = ImageDraw.Draw(img)
        for i, col in enumerate(((255, 95, 86), (255, 189, 46), (39, 201, 63))):
            d.ellipse((14 + i * 20, 12, 26 + i * 20, 24), fill=col)
        y = 38
        for spans in visible:
            x = 16
            for text, color, bold in spans:
                d.text((x, y), text, font=fb if bold else f, fill=color or (225, 225, 230))
                x += f.getlength(text)
            y += lh
        frames.append(img.convert("P", palette=Image.ADAPTIVE, colors=64))
        durations.append(int(a.step * 1000))
    durations[-1] = int(a.hold * 1000)
    frames[0].save(a.gif, save_all=True, append_images=frames[1:], duration=durations, loop=0, optimize=True)
    print(f"wrote {a.gif}: {len(frames)} frames")

if __name__ == "__main__":
    sys.exit(main())
