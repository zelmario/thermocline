"""Screenshots of plgm's Web UI, for a result someone reads without a tunnel.

Run on the app node, next to plgm --webui, in the venv stage.sh shots makes:

    python3 shots.py OUTDIR [SWEEP_ID ...]

It saves the live dashboard (Live Metrics and Latency Analysis), and for each
sweep id the Compare Runs view with that sweep selected: its results table,
the throughput by worker count, and every count on the time charts. With no
sweep ids it takes the ones in /api/run-history.
"""
import json
import sys
import urllib.request

from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:9999"
out = sys.argv[1]
sweeps = sys.argv[2:]
runs = json.load(urllib.request.urlopen(BASE + "/api/run-history"))
runs = runs if isinstance(runs, list) else runs.get("runs", [])
if not sweeps:
    seen = []
    for r in runs:
        s = (r.get("sweep") or {}).get("id")
        if s and s not in seen:
            seen.append(s)
    sweeps = seen

def shot(pg, path):
    pg.wait_for_timeout(5000)
    pg.screenshot(path=path, full_page=True)


with sync_playwright() as p:
    b = p.chromium.launch()
    pg = b.new_page(viewport={"width": 1600, "height": 1000}, device_scale_factor=1.5)
    pg.goto(BASE + "/", wait_until="networkidle")
    pg.wait_for_timeout(2000)
    # A stopped plgm opens on its start page. A stored run's dashboard opens
    # from Completed Runs; compareFromHistory is its Compare sweep button.
    for i, s in enumerate(sweeps, 1):
        mine = [r for r in runs if (r.get("sweep") or {}).get("id") == s]
        last = max(mine, key=lambda r: (r.get("sweep") or {}).get("level", 0))["id"]
        pg.evaluate("([r, s]) => compareFromHistory(r, s)", [last, s])
        shot(pg, f"{out}/sweep{i}-compare.png")
        for tab, name in (("overview", "live-metrics"), ("latency", "latency")):
            pg.click(f"button[data-dashtab={tab}]")
            shot(pg, f"{out}/sweep{i}-{name}.png")
    # Every sweep's runs on the same charts.
    if len(sweeps) > 1:
        pg.click("button[data-dashtab=compare]")
        pg.evaluate("""(ss) => { for (const b of document.querySelectorAll('button[data-sweep]')) if (ss.includes(b.dataset.sweep)) b.click(); }""", sweeps)
        shot(pg, f"{out}/all-compare.png")
    b.close()
print("shots:", out, len(sweeps), "sweeps")
