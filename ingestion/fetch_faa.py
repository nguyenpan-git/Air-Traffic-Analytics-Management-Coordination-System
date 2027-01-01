"""Rebuild data/reference/aircraft.csv.gz and airspace.geojson from the FAA (public domain, no account needed).

Both files are in the repo; run this only to refresh them. Owner names and addresses of the registry are never written.
"""
import csv
import gzip
import io
import json
import os
import tempfile
import urllib.parse
import urllib.request
import zipfile

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "reference")
REGISTRY = "https://registry.faa.gov/database/ReleasableAircraft.zip"
LAYERS = "https://services6.arcgis.com/ssFJjBXIUyZDrSYZ/arcgis/rest/services/{}/FeatureServer/0/query?"
TURBINE = {"2", "3", "4", "5"}  # turboprop, turboshaft, turbojet, turbofan; piston aircraft are mostly private
# In US airspace the approach area (TMA) is class B and the en-route area (FIR) is an ARTCC
AIRSPACE = [("TMA", "Class_Airspace", "CLASS = 'B' AND ICAO_ID IN ('KSAN', 'KLAX')"),
            ("FIR", "Boundary_Airspace", "IDENT = 'ZLA' AND LOCAL_TYPE = 'ARTCC_L'")]


def get(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=120)


def aircraft():
    with tempfile.TemporaryFile() as f:
        f.write(get(REGISTRY).read())
        with zipfile.ZipFile(f) as z:
            table = lambda name: csv.DictReader(io.TextIOWrapper(z.open(name), "utf-8-sig", errors="replace"))
            models = {r["CODE"].strip(): r for r in table("ACFTREF.txt")}
            rows = {}
            for r in table("MASTER.txt"):
                icao24, model = r["MODE S CODE HEX"].strip().lower(), models.get(r["MFR MDL CODE"].strip())
                if icao24 and model and r["TYPE ENGINE"].strip() in TURBINE:
                    rows[icao24] = [icao24, "N" + r["N-NUMBER"].strip(), model["MFR"].strip(), model["MODEL"].strip(),
                                    r["YEAR MFR"].strip(), int(model["NO-ENG"]), int(model["NO-SEATS"])]
    assert len(rows) > 20000, f"only {len(rows)} aircraft: did the FAA change the file?"
    with gzip.GzipFile(os.path.join(OUT, "aircraft.csv.gz"), "wb", mtime=0) as g, io.TextIOWrapper(g, "utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["icao24", "tail_number", "manufacturer", "model", "year_built", "engines", "seats"])
        w.writerows(rows[k] for k in sorted(rows))
    print(len(rows), "aircraft")


def airspace():
    features = []
    for kind, layer, where in AIRSPACE:
        query = dict(where=where, outFields="*", f="geojson", geometryPrecision=4, maxAllowableOffset=0.001)
        found = json.load(get(LAYERS.format(layer) + urllib.parse.urlencode(query)))["features"]
        assert found, f"no {kind} found in {layer}"
        for a in found:
            p = a["properties"]
            limit = lambda side: None if p[f"{side}_VAL"] in (None, -9998) else round(p[f"{side}_VAL"] * 0.3048)
            assert limit("UPPER") is None or p["UPPER_UOM"] == p["LOWER_UOM"] == "FT", p
            features.append({"type": "Feature", "geometry": a["geometry"], "properties": {
                "kind": kind, "ident": p["ICAO_ID"] or p["IDENT"], "name": p["NAME"].strip(), "sector": p["SECTOR"],
                "lower_m": limit("LOWER"), "upper_m": limit("UPPER")}})
    with open(os.path.join(OUT, "airspace.geojson"), "w", encoding="utf-8", newline="\n") as f:
        f.write('{"type": "FeatureCollection", "features": [\n' + ",\n".join(json.dumps(x) for x in features) + "\n]}\n")
    print(len(features), "airspace areas")


if __name__ == "__main__":
    aircraft()
    airspace()
