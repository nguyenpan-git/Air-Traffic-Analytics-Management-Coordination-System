"""ADS-B producer: OpenSky -> JSONL capture -> Kafka topic adsb-events.

MODE=capture  poll OpenSky, save to data/adsb only (no Kafka)
MODE=live     poll OpenSky, save a copy and publish to Kafka
MODE=replay   publish saved captures, shifted so they look like they happen now
"""
import csv, glob, json, math, os, sys, time, urllib.error, urllib.parse, urllib.request

FIELDS = ["icao24", "callsign", "origin_country", "time_position", "last_contact", "longitude", "latitude",
          "baro_altitude", "on_ground", "velocity", "true_track", "vertical_rate", "sensors", "geo_altitude",
          "squawk", "spi", "position_source"]
KEEP = [f for f in FIELDS if f not in ("sensors", "squawk", "spi", "position_source")]
DATA = os.environ.get("ADSB_DIR", os.path.join(os.path.dirname(__file__), "..", "data", "adsb"))
MODE = os.environ.get("MODE", "replay")
POLL = float(os.environ.get("POLL_SECONDS", "10"))
TOPIC = "adsb-events"
_token = {"value": None, "expires": 0.0}
REFERENCE = os.path.normpath(os.path.join(DATA, "..", "reference", "airports.csv"))  # data/adsb may not exist yet


def load_airports():
    """Monitored airports come from ARRIVAL_RUNWAYS (KSAN_27,...), their coordinates from OurAirports."""
    codes = list(dict.fromkeys(r.split("_")[0] for r in os.environ.get("ARRIVAL_RUNWAYS", "KSAN_27").split(",")))
    with open(REFERENCE, encoding="utf-8") as f:
        found = {r["ident"]: (float(r["latitude_deg"]), float(r["longitude_deg"])) for r in csv.DictReader(f) if r["ident"] in codes}
    return {c: found[c] for c in codes}


AIRPORTS = load_airports()


def bbox(lat, lon, km=100):
    dlat = km / 111.0
    dlon = km / (111.0 * math.cos(math.radians(lat)))
    return dict(lamin=lat - dlat, lamax=lat + dlat, lomin=lon - dlon, lomax=lon + dlon)


def auth_header():
    """OAuth2 client credentials when configured, anonymous otherwise."""
    cid, secret = os.environ.get("OPENSKY_CLIENT_ID"), os.environ.get("OPENSKY_CLIENT_SECRET")
    if not (cid and secret):
        return {}
    if time.time() > _token["expires"] - 60:
        body = urllib.parse.urlencode(dict(grant_type="client_credentials", client_id=cid, client_secret=secret)).encode()
        url = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
        tok = json.load(urllib.request.urlopen(url, body, timeout=20))
        _token.update(value=tok["access_token"], expires=time.time() + tok["expires_in"])
    return {"Authorization": f"Bearer {_token['value']}"}


def poll(airport):
    url = "https://opensky-network.org/api/states/all?" + urllib.parse.urlencode(bbox(*AIRPORTS[airport]))
    with urllib.request.urlopen(urllib.request.Request(url, headers=auth_header()), timeout=20) as r:
        body, left = json.load(r), r.headers.get("X-Rate-Limit-Remaining")
    states = [{k: v for k, v in zip(FIELDS, s) if k in KEEP} for s in body["states"] or []]
    return {"airport": airport, "polled_at": body["time"], "states": states}, left


def polls_live():
    os.makedirs(DATA, exist_ok=True)
    path = os.path.join(DATA, time.strftime("opensky_%Y%m%dT%H%M%SZ.jsonl", time.gmtime()))
    limit = int(os.environ.get("MAX_ROUNDS", "0"))
    rounds = 0
    while not limit or rounds < limit:
        start = time.time()
        for airport in AIRPORTS:
            try:
                snap, left = poll(airport)
            except urllib.error.HTTPError as e:
                if e.code != 429:
                    print(f"{airport}: HTTP {e.code}", flush=True)
                    continue
                wait = int(e.headers.get("X-Rate-Limit-Retry-After-Seconds") or 600)
                print(f"OpenSky quota used up, retry in {wait}s (use MODE=replay meanwhile)", flush=True)
                if MODE == "capture":
                    return
                time.sleep(wait)
                continue
            except (OSError, ValueError) as e:
                print(f"{airport}: {e}", flush=True)
                continue
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(snap) + "\n")
            print(f"{airport}: {len(snap['states'])} aircraft, credits left {left}", flush=True)
            yield snap, 0, "opensky-live"
        rounds += 1
        time.sleep(max(0, POLL - (time.time() - start)))


def load_captures():
    snaps = []
    for path in sorted(glob.glob(os.path.join(DATA, "*.jsonl"))):
        with open(path, encoding="utf-8") as f:
            snaps += [s for s in map(json.loads, filter(str.strip, f)) if s["airport"] in AIRPORTS]
    if not snaps:
        sys.exit(f"no capture of {list(AIRPORTS)} in {DATA}: run MODE=capture or MODE=live first")
    # Close the gaps between capture sessions so the replay has no dead time.
    snaps.sort(key=lambda s: s["polled_at"])
    skipped, prev = 0, snaps[0]["polled_at"]
    for s in snaps:
        gap = s["polled_at"] - prev
        prev = s["polled_at"]
        if gap > 60:
            skipped += gap - 10
        s["shift"] = -skipped
    return snaps


def polls_replay():
    snaps = load_captures()
    while True:
        base = int(time.time()) - snaps[0]["polled_at"]
        for s in snaps:
            shift = base + s["shift"]
            time.sleep(max(0, s["polled_at"] + shift - time.time()))
            yield s, shift, "opensky-replay"
        print("capture finished, starting again", flush=True)


def synthetic(now, airport):
    """Test traffic, always labelled source=synthetic: one racetrack hold and one broken record."""
    lat0, lon0 = AIRPORTS[airport][0] + 0.31, AIRPORTS[airport][1] + 0.48
    a = (now % 240) / 240 * 2 * math.pi
    hold = dict(icao24="synth1", callsign="TEST001", origin_country="synthetic", time_position=now, last_contact=now,
                latitude=lat0 + 0.05 * math.cos(a), longitude=lon0 + 0.066 * math.sin(a), baro_altitude=3000.0,
                geo_altitude=3050.0, on_ground=False, velocity=145.0, true_track=(math.degrees(a) + 90) % 360,
                vertical_rate=0.0)
    return [hold, dict(hold, icao24="synth2", callsign="TESTBAD", latitude=None if now % 20 < 10 else 123.0)]


def events(snap, shift, source, with_synthetic):
    for s in snap["states"]:
        e = dict(s, airport=snap["airport"], source=source)
        for k in ("time_position", "last_contact"):
            if e[k] is not None:
                e[k] += shift
        yield e
    if with_synthetic and snap["airport"] == next(iter(AIRPORTS)):
        for s in synthetic(snap["polled_at"] + shift, snap["airport"]):
            yield dict(s, airport=snap["airport"], source="synthetic")


def main():
    if MODE == "capture":
        for _ in polls_live():
            pass
        return
    from confluent_kafka import Producer
    failed = []
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "acks": "all", "enable.idempotence": True})
    with_synthetic = os.environ.get("SYNTHETIC", "1") == "1"
    for snap, shift, source in polls_live() if MODE == "live" else polls_replay():
        n = 0
        for e in events(snap, shift, source, with_synthetic):
            producer.produce(TOPIC, key=e["icao24"], value=json.dumps(e),
                             on_delivery=lambda err, _: failed.append(err) if err else None)
            n += 1
        if producer.flush(30) or failed:
            sys.exit(f"Kafka delivery failed: {failed[:1]}")  # container restarts and retries
        print(f"{source} {snap['airport']}: sent {n}", flush=True)


if __name__ == "__main__":
    main()
