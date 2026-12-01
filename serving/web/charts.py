"""Small SVG charts drawn on the server: list-row sparklines and weekly activity bars.

Pure functions returning SVG markup, so they're unit-tested and the list renders without
JavaScript. The project page's interactive chart is drawn in the browser (static/site.js),
because its toggles and hover redraw it.
"""

from __future__ import annotations

from collections.abc import Sequence

from markupsafe import Markup, escape

from serving.web.view import avg7


def sparkline(vals: Sequence[float | None], color: str, days: int = 90, width: int = 96,
              height: int = 30) -> Markup:
    """7-day averages of the last `days` days, from a zero baseline, ending in a dot.

    A series shorter than `days` (Docker history starts in October) sits at the right edge,
    so every sparkline shares one time axis.
    """
    avgs = avg7(vals)[-days:]
    pts = [(i + days - len(avgs), v) for i, v in enumerate(avgs) if v is not None]
    svg = (f'<svg class="spark" width="{width}" height="{height}" '
           f'viewBox="0 0 {width} {height}" aria-hidden="true">')
    if not pts:
        return Markup(svg + "</svg>")
    top = max(max(v for _, v in pts), 0) or 1
    low = min(min(v for _, v in pts), 0)

    def x(i: int) -> float:
        return 3 + i * (width - 9) / (days - 1)

    def y(v: float) -> float:
        return height - 3 - (v - low) / ((top - low) or 1) * (height - 8)

    line = "".join(f"{'L' if k else 'M'}{x(i):.1f} {y(v):.1f}" for k, (i, v) in enumerate(pts))
    base = y(0)
    area = f"{line}L{x(pts[-1][0]):.1f} {base:.1f}L{x(pts[0][0]):.1f} {base:.1f}Z"
    ex, ey = x(pts[-1][0]), y(pts[-1][1])
    color = escape(color)
    return Markup(
        f'{svg}<path d="{area}" fill="{color}" fill-opacity="0.1"/>'
        f'<path d="{line}" fill="none" stroke="{color}" stroke-width="1.75" '
        f'stroke-linejoin="round" stroke-linecap="round"/>'
        f'<circle cx="{ex:.1f}" cy="{ey:.1f}" r="3" fill="{color}" stroke="#fff" '
        f'stroke-width="2"/></svg>'
    )


def bars(totals: Sequence[int], titles: Sequence[str], width: int = 200,
         height: int = 54) -> Markup:
    """One column per week, the latest one darker. Each column's title names its total.

    Columns fill 70% of their slot, so the gaps read as week boundaries, not daily ticks.
    """
    top = max(max(totals, default=0), 1)
    bw = width / max(len(totals), 1)
    cols = []
    for i, (v, title) in enumerate(zip(totals, titles, strict=True)):
        h = max(1.0, v / top * (height - 2))
        last = ' class="last"' if i == len(totals) - 1 else ""
        cols.append(f'<rect{last} x="{i * bw + bw * 0.15:.1f}" y="{height - h:.1f}" '
                    f'width="{bw * 0.7:.1f}" height="{h:.1f}" rx="1.5">'
                    f"<title>{escape(title)}</title></rect>")
    return Markup(f'<svg class="bars" viewBox="0 0 {width} {height}" height="{height}" '
                  f'preserveAspectRatio="none" aria-hidden="true">{"".join(cols)}</svg>')
