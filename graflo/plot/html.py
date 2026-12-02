"""One self-contained HTML page around a drawn SVG, with pan and zoom.

The page carries the SVG inline and a short inline script, so it opens from a
file with no network and loads no third-party code. The layout is the one
Graphviz drew for every other format; the browser only moves the view.
"""

from __future__ import annotations

import html

_PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<link rel="icon" href="data:,">
<style>
  html, body {{ margin: 0; height: 100%; background: #ffffff; }}
  body {{ display: flex; flex-direction: column; font: 14px Helvetica, Arial, sans-serif; color: #293241; }}
  header {{ display: flex; align-items: center; gap: 8px; padding: 8px 16px; border-bottom: 1px solid #E2E8F0; }}
  header h1 {{ font-size: 14px; font-weight: 600; margin: 0 auto 0 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }}
  header button {{ font: inherit; min-width: 32px; padding: 4px 10px; border: 1px solid #94A3B8; border-radius: 4px; background: #F1F5F9; color: #293241; cursor: pointer; }}
  header button:hover {{ background: #EDF2F8; border-color: #224777; }}
  #view {{ flex: 1; min-height: 0; overflow: hidden; cursor: grab; touch-action: none; }}
  #view.dragging {{ cursor: grabbing; }}
  #view > svg {{ display: block; width: 100%; height: 100%; }}
</style>
</head>
<body>
<header>
  <h1>{title}</h1>
  <button type="button" id="zoom-out" title="Zoom out (-)">&minus;</button>
  <button type="button" id="zoom-in" title="Zoom in (+)">+</button>
  <button type="button" id="fit" title="Fit to window (0)">Fit</button>
</header>
<div id="view">
{svg}
</div>
<script>
(function () {{
  var view = document.getElementById("view");
  var svg = view.querySelector("svg");
  if (!svg) return;
  var box = svg.viewBox.baseVal;
  var home = {{x: box.x, y: box.y, width: box.width, height: box.height}};
  svg.removeAttribute("width");
  svg.removeAttribute("height");
  svg.setAttribute("preserveAspectRatio", "xMidYMid meet");
  function set(x, y, width, height) {{
    svg.setAttribute("viewBox", [x, y, width, height].join(" "));
  }}
  function fit() {{ set(home.x, home.y, home.width, home.height); }}
  function toDrawing(clientX, clientY) {{
    var point = svg.createSVGPoint();
    point.x = clientX;
    point.y = clientY;
    return point.matrixTransform(svg.getScreenCTM().inverse());
  }}
  function zoom(factor, clientX, clientY) {{
    var b = svg.viewBox.baseVal;
    var at = clientX === undefined
      ? {{x: b.x + b.width / 2, y: b.y + b.height / 2}}
      : toDrawing(clientX, clientY);
    set(at.x - (at.x - b.x) / factor, at.y - (at.y - b.y) / factor,
        b.width / factor, b.height / factor);
  }}
  view.addEventListener("wheel", function (event) {{
    event.preventDefault();
    zoom(event.deltaY < 0 ? 1.2 : 1 / 1.2, event.clientX, event.clientY);
  }}, {{passive: false}});
  var drag = null;
  view.addEventListener("pointerdown", function (event) {{
    drag = toDrawing(event.clientX, event.clientY);
    view.setPointerCapture(event.pointerId);
    view.classList.add("dragging");
  }});
  view.addEventListener("pointermove", function (event) {{
    if (!drag) return;
    var now = toDrawing(event.clientX, event.clientY);
    var b = svg.viewBox.baseVal;
    set(b.x + drag.x - now.x, b.y + drag.y - now.y, b.width, b.height);
  }});
  function release() {{ drag = null; view.classList.remove("dragging"); }}
  view.addEventListener("pointerup", release);
  view.addEventListener("pointercancel", release);
  document.getElementById("zoom-in").addEventListener("click", function () {{ zoom(1.5); }});
  document.getElementById("zoom-out").addEventListener("click", function () {{ zoom(1 / 1.5); }});
  document.getElementById("fit").addEventListener("click", fit);
  document.addEventListener("keydown", function (event) {{
    if (event.key === "+" || event.key === "=") zoom(1.5);
    else if (event.key === "-") zoom(1 / 1.5);
    else if (event.key === "0") fit();
  }});
}})();
</script>
</body>
</html>
"""


def svg_page(svg: bytes, *, title: str) -> bytes:
    """*svg* inline in one HTML page with pan and zoom, titled *title*.

    The XML declaration, doctype and comments Graphviz writes before the
    ``<svg>`` element are dropped: in HTML the element stands alone.

    Raises:
        ValueError: *svg* holds no ``<svg`` element.
    """
    text = svg.decode("utf-8")
    start = text.find("<svg")
    if start < 0:
        raise ValueError("not an SVG drawing: no <svg> element")
    page = _PAGE.format(title=html.escape(title), svg=text[start:].strip())
    return page.encode("utf-8")


__all__ = ["svg_page"]
