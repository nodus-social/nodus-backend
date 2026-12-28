#!/usr/bin/env python3
"""Rasterises `icon.svg` into `icon.png`.

The SVG is the source of truth; this exists because federation and older clients still ask
for a PNG, and shipping a hand-edited binary with no way to regenerate it is worse than
shipping the small script that makes it. Run from this directory: `python3 build_icon.py`.
"""

import shutil
import subprocess
import sys

SIZE = 512
SVG = "icon.svg"
PNG = "icon.png"


def main():
    if rsvg := shutil.which("rsvg-convert"):
        subprocess.run(
            [rsvg, "-w", str(SIZE), "-h", str(SIZE), SVG, "-o", PNG],
            check=True,
        )
        return
    if magick := shutil.which("magick"):
        subprocess.run(
            [
                magick,
                "-background",
                "none",
                "-density",
                "384",
                SVG,
                "-resize",
                f"{SIZE}x{SIZE}",
                PNG,
            ],
            check=True,
        )
        return
    sys.exit("error: need rsvg-convert or magick to rasterise icon.svg into icon.png")


if __name__ == "__main__":
    main()
