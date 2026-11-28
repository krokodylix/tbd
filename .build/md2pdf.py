#!/usr/bin/env python3
"""Markdown → PDF w stylu sprawozdania (A4 poziomo), tylko biblioteka standardowa.

Markdown renderuje marked, diagramy ```mermaid``` renderuje mermaid (oba pobierane raz do .build/vendor/),
a PDF drukuje headless Firefox przez geckodriver (WebDriver „Print Page”).

    python3 .build/md2pdf.py zadanie3_floci.md pdf/z5-floci.pdf --title "z5 – floci"
    python3 .build/md2pdf.py zadanie1_lineage.md pdf/z5-lineage.pdf --title "z5 – raport lineage" --zalacznik

--zalacznik przenosi zrzuty ekranu do załącznika na końcu (siatka 2 kolumny), a w tekście zostawia „→ rys. N”.
"""

import argparse
import base64
import html
import json
import mimetypes
import re
import shutil
import socket
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BUILD = Path(__file__).resolve().parent
VENDOR = {
    "marked.min.js": "https://cdn.jsdelivr.net/npm/marked@12.0.2/marked.min.js",
    "mermaid.min.js": "https://cdn.jsdelivr.net/npm/mermaid@10.9.1/dist/mermaid.min.js",
}
IMG = re.compile(r"!\[([^\]]*)\]\(([^)\s]+)\)")

CSS = """
@page { size: A4 landscape; margin: 10mm; }
body { font-family: "DejaVu Sans", "Liberation Sans", sans-serif; font-size: 9pt; line-height: 1.4;
       color: #1f2328; background: #fff; margin: 0; }
h1 { font-size: 17pt; margin: 0 0 6pt; }
h2 { font-size: 13pt; margin: 14pt 0 5pt; padding-bottom: 2pt; border-bottom: 1px solid #d0d7de; }
h3 { font-size: 11pt; margin: 10pt 0 4pt; }
h2, h3 { break-after: avoid; }
p, ul, ol { margin: 0 0 5pt; }
code { font-family: "DejaVu Sans Mono", monospace; font-size: 7.5pt; background: #eff1f3;
       padding: 0 2px; border-radius: 3px; }
pre { background: #f6f8fa; padding: 6pt 8pt; border-radius: 4px; break-inside: avoid; white-space: pre-wrap; }
pre code { background: none; padding: 0; }
blockquote { margin: 0 0 6pt; padding: 2pt 8pt; border-left: 4px solid #d0d7de; color: #57606a; }
table { border-collapse: collapse; margin: 0 0 6pt; width: 100%; }
th, td { border: 1px solid #d0d7de; padding: 2pt 5pt; vertical-align: top; text-align: left; }
th { background: #f6f8fa; }
tr { break-inside: avoid; }
img { max-width: 100%; max-height: 165mm; border: 1px solid #d0d7de; display: block; margin: 4pt 0; }
.mermaid { text-align: center; break-inside: avoid; margin: 6pt 0; }
.mermaid svg { max-width: 100%; max-height: 120mm; }
.ref { color: #57606a; font-style: italic; }
.brak { border: 2px dashed #cf222e; color: #cf222e; padding: 20pt; text-align: center; }
.zalacznik { break-before: page; }
.zalacznik .siatka { display: grid; grid-template-columns: 1fr 1fr; gap: 8pt; }
figure { margin: 0; break-inside: avoid; }
figure img { max-height: 80mm; margin: 0 auto; }
figcaption { text-align: right; font-style: italic; color: #57606a; font-size: 8pt; }
"""

JS = """
const md = document.getElementById('md').textContent;
document.getElementById('tresc').innerHTML = marked.parse(md, { gfm: true });
document.querySelectorAll('code.language-mermaid').forEach(c => {
  const d = document.createElement('div');
  d.className = 'mermaid';
  d.textContent = c.textContent;
  c.parentElement.replaceWith(d);
});
mermaid.initialize({ startOnLoad: false, theme: 'neutral', flowchart: { htmlLabels: true } });
mermaid.run().catch(e => console.error(e)).finally(() => {
  Promise.all([...document.images].map(i => i.decode().catch(() => {}))).then(() => { window.__gotowe = true; });
});
"""


def vendor(name):
    path = BUILD / "vendor" / name
    if not path.exists():
        path.parent.mkdir(exist_ok=True)
        urllib.request.urlretrieve(VENDOR[name], path)
    return path.read_text(encoding="utf-8")


def data_uri(path):
    mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    return f"data:{mime};base64," + base64.b64encode(path.read_bytes()).decode()


def build_html(src, title, zalacznik):
    text = src.read_text(encoding="utf-8")
    rysunki = []

    def obraz(m):
        alt, ref = m.group(1), m.group(2)
        if not (src.parent / ref).exists():
            print(f"UWAGA: brak pliku {ref}, w PDF zostaje puste miejsce")
            return f'<p class="brak">[brak zrzutu: {html.escape(ref)}]</p>'
        uri = data_uri(src.parent / ref)
        if not zalacznik:
            return f"![{alt}]({uri})"
        rysunki.append((alt, uri))
        return f'<span class="ref">→ rys. {len(rysunki)}: {html.escape(alt)} (załącznik)</span>'

    text = IMG.sub(obraz, text)
    aneks = ""
    if rysunki:
        figs = "".join(
            f'<figure><img src="{u}" alt="{html.escape(a)}"><figcaption>Rys. {i}. {html.escape(a)}</figcaption></figure>'
            for i, (a, u) in enumerate(rysunki, 1)
        )
        aneks = f'<section class="zalacznik"><h2>Załącznik: zrzuty ekranu</h2><div class="siatka">{figs}</div></section>'

    # </script> w treści zamknąłby blok z Markdownem
    md = text.replace("</script", "<\\/script")
    return f"""<!doctype html>
<html lang="pl"><head><meta charset="utf-8"><title>{html.escape(title)}</title><style>{CSS}</style></head>
<body><main id="tresc"></main>{aneks}
<script type="text/markdown" id="md">{md}</script>
<script>{vendor("marked.min.js")}</script>
<script>{vendor("mermaid.min.js")}</script>
<script>{JS}</script>
</body></html>"""


def serve(page):
    """Snap Firefox nie czyta ukrytych katalogów (.build/), więc HTML idzie przez localhost."""

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(page.encode())

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def wd(port, method, path, body=None):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.load(r)["value"]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def print_pdf(url, timeout=60):
    gecko = shutil.which("geckodriver") or "/snap/bin/geckodriver"
    port = free_port()
    proc = subprocess.Popen([gecko, "--port", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            try:
                wd(port, "GET", "/status")
                break
            except OSError:
                time.sleep(0.1)
        caps = {"capabilities": {"alwaysMatch": {"moz:firefoxOptions": {"args": ["-headless"]}}}}
        sid = wd(port, "POST", "/session", caps)["sessionId"]
        try:
            wd(port, "POST", f"/session/{sid}/url", {"url": url})
            end = time.time() + timeout
            while not wd(port, "POST", f"/session/{sid}/execute/sync", {"script": "return !!window.__gotowe", "args": []}):
                if time.time() > end:
                    raise TimeoutError("strona nie wyrenderowała się (marked/mermaid)")
                time.sleep(0.2)
            pdf = wd(port, "POST", f"/session/{sid}/print", {
                "orientation": "landscape",
                "page": {"width": 21.0, "height": 29.7},
                "margin": {"top": 1, "bottom": 1, "left": 1, "right": 1},
                "background": True,
                "shrinkToFit": True,
            })
        finally:
            wd(port, "DELETE", f"/session/{sid}")
    finally:
        proc.terminate()
    return base64.b64decode(pdf)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("src", type=Path, help="plik Markdown")
    ap.add_argument("out", type=Path, help="wyjściowy PDF")
    ap.add_argument("--title", help="tytuł dokumentu (domyślnie pierwszy nagłówek #)")
    ap.add_argument("--zalacznik", action="store_true", help="zrzuty ekranu w załączniku na końcu")
    a = ap.parse_args()

    src = a.src.resolve()
    title = a.title or next(
        (l[2:].strip() for l in src.read_text(encoding="utf-8").splitlines() if l.startswith("# ")), src.stem)
    page = build_html(src, title, a.zalacznik)

    html_out = BUILD / "html" / f"{a.out.stem}.html"
    html_out.parent.mkdir(exist_ok=True)
    html_out.write_text(page, encoding="utf-8")

    srv = serve(page)
    try:
        pdf = print_pdf(f"http://127.0.0.1:{srv.server_address[1]}/")
    finally:
        srv.shutdown()
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_bytes(pdf)
    print(f"{a.out} ({len(pdf) // 1024} KB), HTML: {html_out.relative_to(BUILD.parent)}")


if __name__ == "__main__":
    main()
