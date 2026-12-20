"""Inline SVG charts for study results. No JavaScript, no external assets.

One small bar chart per platform (small multiples, so platforms with very different volumes
are each readable on their own axis). Bars are split into records matching the topic keywords
(dark) and all other records (light, same hue). Every bar has a native SVG tooltip.
"""

from __future__ import annotations

import math
from html import escape

from cct.study.analysis import PlatformSummary

ON_TOPIC = "#257de0"
OTHER = "#b9d3f3"
GRID = "#dedbd3"
TEXT = "#3a3a3a"
MUTED = "#5d5d5d"


def _fmt(v: float) -> str:
    if v >= 1_000_000:
        return f"{v / 1_000_000:.1f}M"
    if v >= 10_000:
        return f"{v / 1000:.0f}k"
    if v >= 1000:
        return f"{v / 1000:.1f}k"
    return f"{v:.0f}"


def _nice_max(v: float) -> float:
    """Smallest 1, 2, 2.5 or 5 x 10^k that is >= v."""
    if v <= 0:
        return 1.0
    mag = 10 ** math.floor(math.log10(v))
    return float(next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= v))


def timeline_svg(
    s: PlatformSummary,
    title: str,
    bin_hours: int,
    width: int = 400,
    height: int = 180,
) -> str:
    """Bar chart of volume per time bin for one platform."""
    left, right, top, bottom = 44, 10, 14, 34
    plot_w, plot_h = width - left - right, height - top - bottom
    bins = s.bins
    vmax = _nice_max(max((b.total for b in bins), default=0.0))
    parts = [
        f'<svg class="chart" viewBox="0 0 {width} {height}" width="100%" role="img" '
        f'aria-label="{escape(title)}: {escape(s.volume_unit)} per {bin_hours} hours" '
        'xmlns="http://www.w3.org/2000/svg">'
    ]
    for frac in (0, 0.5, 1):
        y = top + plot_h * (1 - frac)
        parts.append(
            f'<line x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}" '
            f'stroke="{GRID}" stroke-width="1"/>'
            f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end" font-size="11" '
            f'fill="{MUTED}">{_fmt(vmax * frac)}</text>'
        )
    if not bins:
        parts.append(
            f'<text x="{left + plot_w / 2}" y="{top + plot_h / 2}" text-anchor="middle" '
            f'font-size="12" fill="{MUTED}">No records</text></svg>'
        )
        return "".join(parts)
    slot = plot_w / len(bins)
    bar_w = max(2.0, min(28.0, slot - 2))
    for i, b in enumerate(bins):
        x = left + i * slot + (slot - bar_w) / 2
        h_total = plot_h * (b.total / vmax) if vmax else 0
        h_topic = plot_h * (b.on_topic / vmax) if vmax else 0
        base = top + plot_h
        when = b.start.strftime("%b %d %H:%M") if bin_hours < 24 else b.start.strftime("%b %d")
        tip = (
            f"{when} UTC: {_fmt(b.total)} {s.volume_unit}, "
            f"{_fmt(b.on_topic)} matching the topic keywords"
        )
        parts.append(f"<g><title>{escape(tip)}</title>")
        # Hit target wider than the mark.
        parts.append(
            f'<rect x="{left + i * slot:.1f}" y="{top}" width="{slot:.1f}" height="{plot_h}" '
            'fill="transparent"/>'
        )
        if h_total > 0:
            parts.append(
                f'<rect x="{x:.1f}" y="{base - h_total:.1f}" width="{bar_w:.1f}" '
                f'height="{h_total:.1f}" rx="2" fill="{OTHER}"/>'
            )
        if h_topic > 0:
            parts.append(
                f'<rect x="{x:.1f}" y="{base - h_topic:.1f}" width="{bar_w:.1f}" '
                f'height="{h_topic:.1f}" rx="2" fill="{ON_TOPIC}"/>'
            )
        parts.append("</g>")
        if b.start.hour == 0:
            parts.append(
                f'<line x1="{left + i * slot:.1f}" x2="{left + i * slot:.1f}" y1="{top + plot_h}" '
                f'y2="{top + plot_h + 4}" stroke="{MUTED}"/>'
                f'<text x="{left + i * slot + 2:.1f}" y="{height - 12}" font-size="11" '
                f'fill="{TEXT}">{b.start.strftime("%b %d")}</text>'
            )
    parts.append("</svg>")
    return "".join(parts)
