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
# Worker counts drawn for every sweep on the shared time charts.
PICK = __import__("os").environ.get("PICK", "32,64,256")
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
        # Named after the sweep's label, so a file says which arm it shows.
        label = (mine[0].get("sweep") or {}).get("label") or f"sweep{i}"
        name = "".join(c if c.isalnum() else "-" for c in label.lower()).strip("-")
        pg.evaluate("([r, s]) => compareFromHistory(r, s)", [last, s])
        shot(pg, f"{out}/{name}-compare.png")
        for tab, view in (("overview", "live-metrics"), ("latency", "latency")):
            pg.click(f"button[data-dashtab={tab}]")
            shot(pg, f"{out}/{name}-{view}.png")
    # The same worker counts of every sweep on the time charts, side by side:
    # Compare Runs draws at most 8 lines, so not every count of two sweeps.
    if len(sweeps) > 1:
        pg.click("button[data-dashtab=compare]")
        pg.wait_for_timeout(2000)
        pg.get_by_role("button", name="Clear").first.click()
        counts = [f" - {w} workers" for w in PICK.split(",")]
        ticked = pg.evaluate("""(counts) => {
            let n = 0;
            for (const cb of document.querySelectorAll('input[type=checkbox]')) {
                const box = cb.closest('div, fieldset, label');
                let el = cb, txt = '';
                for (let i = 0; i < 4 && el; i++, el = el.parentElement) { txt = el.textContent || ''; if (/ workers/.test(txt)) break; }
                if (counts.some(c => txt.includes(c)) && !cb.checked) { cb.click(); n++; }
            }
            return n; }""", counts)
        print("ticked", ticked)
        shot(pg, f"{out}/all-compare.png")
    b.close()
print("shots:", out, len(sweeps), "sweeps")
