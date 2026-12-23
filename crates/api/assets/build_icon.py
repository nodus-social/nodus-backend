#!/usr/bin/env python3
"""Rasterises `icon.svg` into `icon.png`.

The SVG is the source of truth; this exists because federation and older clients still ask
for a PNG, and shipping a hand-edited binary with no way to regenerate it is worse than
shipping the small script that makes it. Run from this directory: `python3 build_icon.py`.
"""

import struct
import zlib

SIZE = 512
SUPERSAMPLE = 4

BACKGROUND = (0x0F, 0x17, 0x2A)
WHITE = (255, 255, 255)

RADIUS = 128
STROKE = 48
HALF_STROKE = STROKE // 2

LEFT_X = 188
RIGHT_X = 324
STEM_TOP_Y = 224
STEM_BOTTOM_Y = 344
ARCH_CENTER_X = (LEFT_X + RIGHT_X) // 2
ARCH_CENTER_Y = 292
ARCH_RADIUS = (RIGHT_X - LEFT_X) // 2


def inside_rounded(x, y):
    if x < 0 or y < 0 or x > SIZE or y > SIZE:
        return False
    cx = min(max(x, RADIUS), SIZE - RADIUS)
    cy = min(max(y, RADIUS), SIZE - RADIUS)
    return (x - cx) ** 2 + (y - cy) ** 2 <= RADIUS**2


def on_segment(x, y, x1, y1, x2, y2, half_width):
    dx, dy = x2 - x1, y2 - y1
    length = dx * dx + dy * dy
    if length == 0:
        return (x - x1) ** 2 + (y - y1) ** 2 <= half_width**2
    t = ((x - x1) * dx + (y - y1) * dy) / length
    t = 0.0 if t < 0 else 1.0 if t > 1 else t
    px, py = x1 + t * dx, y1 + t * dy
    return (x - px) ** 2 + (y - py) ** 2 <= half_width**2


def on_arch(x, y):
    if y > ARCH_CENTER_Y:
        return False
    dx = x - ARCH_CENTER_X
    dy = y - ARCH_CENTER_Y
    distance_squared = dx * dx + dy * dy
    inner = ARCH_RADIUS - HALF_STROKE
    outer = ARCH_RADIUS + HALF_STROKE
    return inner * inner <= distance_squared <= outer * outer


def on_n(x, y):
    if x < LEFT_X - HALF_STROKE or x > RIGHT_X + HALF_STROKE:
        return False
    if y < STEM_TOP_Y - HALF_STROKE or y > STEM_BOTTOM_Y + HALF_STROKE:
        return False
    if on_segment(x, y, LEFT_X, STEM_TOP_Y, LEFT_X, STEM_BOTTOM_Y, HALF_STROKE):
        return True
    if on_segment(x, y, RIGHT_X, ARCH_CENTER_Y, RIGHT_X, STEM_BOTTOM_Y, HALF_STROKE):
        return True
    return on_arch(x, y)


def colour_at(x, y):
    if on_n(x, y):
        return WHITE
    if inside_rounded(x, y):
        return BACKGROUND
    return None


def render():
    step = 1.0 / SUPERSAMPLE
    samples = SUPERSAMPLE * SUPERSAMPLE
    rows = []
    for py in range(SIZE):
        row = bytearray()
        row.append(0)
        for px in range(SIZE):
            counts = {}
            for sy in range(SUPERSAMPLE):
                y = py + (sy + 0.5) * step
                for sx in range(SUPERSAMPLE):
                    x = px + (sx + 0.5) * step
                    colour = colour_at(x, y)
                    if colour is not None:
                        counts[colour] = counts.get(colour, 0) + 1
            r = sum(c[0] * n for c, n in counts.items())
            g = sum(c[1] * n for c, n in counts.items())
            b = sum(c[2] * n for c, n in counts.items())
            covered = sum(counts.values())
            if covered == 0:
                row.extend((0, 0, 0, 0))
                continue
            row.extend(
                (
                    round(r / covered),
                    round(g / covered),
                    round(b / covered),
                    round(255 * covered / samples),
                )
            )
        rows.append(bytes(row))
    return b"".join(rows)


def chunk(kind, payload):
    return (
        struct.pack(">I", len(payload))
        + kind
        + payload
        + struct.pack(">I", zlib.crc32(kind + payload) & 0xFFFFFFFF)
    )


def main():
    raw = render()
    header = struct.pack(">IIBBBBB", SIZE, SIZE, 8, 6, 0, 0, 0)
    png = (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", header)
        + chunk(b"IDAT", zlib.compress(raw, 9))
        + chunk(b"IEND", b"")
    )
    with open("icon.png", "wb") as handle:
        handle.write(png)


if __name__ == "__main__":
    main()
