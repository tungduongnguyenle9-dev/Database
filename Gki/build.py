#!/usr/bin/env python3
"""Ghep 4 file slide trong parts/ + template.html thanh index.html."""
from pathlib import Path
import re

GKI_DIR = Path(__file__).resolve().parent
TEMPLATE = GKI_DIR / "template.html"
OUTPUT = GKI_DIR / "index.html"
PARTS = [
    GKI_DIR / "parts" / "01_qtrang.html",
    GKI_DIR / "parts" / "02_tduong.html",
    GKI_DIR / "parts" / "03_hiep.html",
    GKI_DIR / "parts" / "04_bao.html",
]


def main() -> None:
    template = TEMPLATE.read_text(encoding="utf-8")
    if "{{SLIDES}}" not in template:
        raise SystemExit("Khong tim thay placeholder {{SLIDES}} trong template.html")

    chunks = []
    for path in PARTS:
        if not path.exists():
            raise SystemExit(f"Thieu file: {path}")
        chunks.append(path.read_text(encoding="utf-8").rstrip("\n"))

    html = template.replace("{{SLIDES}}", "\n\n".join(chunks), 1)
    OUTPUT.write_text(html, encoding="utf-8")

    slide_count = len(re.findall(r'<section\b[^>]*class="slide\b', html))
    print(f"Da build thanh cong: {OUTPUT} ({slide_count} slides)")


if __name__ == "__main__":
    main()
