"""Simulated ground operations in PostgreSQL. Every write reaches Kafka through Debezium.

  seed                     runways (OurAirports), flights and slots for aircraft now on the radar
  close RUNWAY             close a runway      (scenario 1)
  open RUNWAY              open it again
  delay [RUNWAY]           move a slot to 60 s after its neighbour (scenario 2)
  gate                     change a gate       (scenario 3)
  delete                   delete one flight with its slot and gate (scenario 3, tombstones)
  run [MINUTES]            random changes every few seconds
"""
import csv
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

import psycopg2

DATA = os.environ.get("DATA_DIR", "/app/data")
ARRIVALS = {}  # airport -> runway ends used for arrivals
for _r in os.environ.get("ARRIVAL_RUNWAYS", "KSAN_27").split(","):
    ARRIVALS.setdefault(_r.split("_")[0], []).append(_r)
SPACING_S = 180  # normal spacing, above the 120 s alert limit


def log(text):
    print(f"[SIM] {datetime.now(timezone.utc):%H:%M:%S} UTC {text}", flush=True)


def one(cur, sql, args=()):
    cur.execute(sql, args)
    return cur.fetchone()


def seed(cur):
    cur.execute("DELETE FROM gate_assignments; DELETE FROM runway_slots; DELETE FROM flight_schedules; DELETE FROM runway_status")
    with open(f"{DATA}/reference/runways.csv", encoding="utf-8") as f:
        runways = [(f"{r['airport_ident']}_{r[e]}", r["airport_ident"]) for r in csv.DictReader(f)
                   if r["airport_ident"] in ARRIVALS and r["closed"] == "0" for e in ("le_ident", "he_ident")]
    for runway_id, airport in runways:
        cur.execute("INSERT INTO runway_status (runway_id, airport_icao, status) VALUES (%s, %s, 'OPEN')", (runway_id, airport))
    with open(f"{DATA}/reference/airports.csv", encoding="utf-8") as f:
        places = {r["ident"]: (float(r["latitude_deg"]), float(r["longitude_deg"])) for r in csv.DictReader(f) if r["ident"] in ARRIVALS}
    now = datetime.now(timezone.utc)
    for airport, used in ARRIVALS.items():
        # Slots start 5 minutes from now
        # Search areas can overlap (KSAN/KLAX): an aircraft goes to the airport it approaches, else the nearer one
        cur.execute("""SELECT callsign FROM serving.aircraft_latest a
            WHERE airport = %s AND NOT on_ground AND callsign ~ '^[A-Z]{3}[0-9]' AND source <> 'synthetic'
              AND event_ts > now() - interval '2 minutes'
              -- not approaching yet: still take it when it flies towards the airport, is not climbing and not just passing over
              AND (inbound OR (vertical_rate <= 0.5 AND altitude_m < 8000
                AND (%s - latitude) * cosd(true_track) + (%s - longitude) * cosd(latitude) * sind(true_track) > 0))
              AND NOT EXISTS (SELECT 1 FROM serving.aircraft_latest o WHERE o.icao24 = a.icao24 AND o.airport <> a.airport
                AND o.event_ts > now() - interval '2 minutes' AND (o.inbound, -o.distance_km) > (a.inbound, -a.distance_km))
            ORDER BY inbound DESC, distance_km LIMIT 16""", (airport, *places[airport]))
        flights = [r[0] for r in cur.fetchall()]
        for i, callsign in enumerate(flights):
            fid = f"{callsign}-{airport}-{now:%Y%m%d%H%M}"
            slot = now + timedelta(seconds=300 + (i // len(used)) * SPACING_S)
            cur.execute("INSERT INTO flight_schedules VALUES (%s, %s, %s, NULL, %s, %s, %s, 'EN_ROUTE', now())",
                        (fid, callsign, callsign[:3], airport, slot, slot))
            cur.execute("INSERT INTO runway_slots VALUES (%s, %s, %s, %s, 'ARRIVAL', %s, 'CONFIRMED', now())",
                        (f"S-{fid}", fid, callsign, used[i % len(used)], slot))
            cur.execute("INSERT INTO gate_assignments VALUES (%s, %s, %s, %s, %s, 'ASSIGNED', now())",
                        (f"G-{fid}", fid, callsign, airport, f"{random.choice('ABC')}{random.randint(1, 40)}"))
        log(f"{airport}: {len(flights)} flights with slots" + ("" if flights else " - no aircraft on the radar yet, start the stream first"))


def set_runway(cur, runway, status, reason=None):
    cur.execute("UPDATE runway_status SET status = %s, reason = %s, updated_at = now() WHERE runway_id = %s", (status, reason, runway))
    if not cur.rowcount:
        sys.exit(f"unknown runway {runway}")
    log(f"runway {runway} -> {status}")


def close(cur, runway):
    set_runway(cur, runway, "CLOSED", "bảo trì đột xuất")


def open_(cur, runway):
    set_runway(cur, runway, "OPEN")


def delay(cur, runway=None):
    row = one(cur, """SELECT a.callsign, b.slot_id, b.flight_id, b.callsign, a.allocated_slot_time, a.runway_id
        FROM runway_slots a JOIN runway_slots b ON b.runway_id = a.runway_id AND b.allocated_slot_time > a.allocated_slot_time
        WHERE a.allocated_slot_time > now() + interval '2 minutes' AND (%s::text IS NULL OR a.runway_id = %s)
        ORDER BY random() LIMIT 1""", (runway, runway))
    if not row:
        return log("no pair of upcoming slots, run seed again")
    first, slot_id, flight_id, second, t, rw = row
    t += timedelta(seconds=60)
    cur.execute("UPDATE runway_slots SET allocated_slot_time = %s, slot_status = 'REASSIGNED', updated_at = now() WHERE slot_id = %s", (t, slot_id))
    cur.execute("UPDATE flight_schedules SET estimated_arrival = %s, status = 'DELAYED', updated_at = now() WHERE flight_id = %s", (t, flight_id))
    log(f"slot of {second} moved to 60 s after {first} on {rw}")


def gate(cur):
    row = one(cur, """UPDATE gate_assignments SET gate_code = %s, status = 'CHANGED', updated_at = now()
        WHERE assignment_id = (SELECT assignment_id FROM gate_assignments ORDER BY random() LIMIT 1) RETURNING callsign, gate_code""",
              (f"{random.choice('ABC')}{random.randint(1, 40)}",))
    log(f"gate of {row[0]} -> {row[1]}" if row else "no gates, run seed first")


def delete(cur):
    row = one(cur, "SELECT flight_id FROM flight_schedules ORDER BY random() LIMIT 1")
    if not row:
        return log("no flights, run seed first")
    for table in ("gate_assignments", "runway_slots", "flight_schedules"):
        cur.execute(f"DELETE FROM {table} WHERE flight_id = %s", row)
    log(f"deleted {row[0]}")


def main():
    cmds = {"seed": seed, "close": close, "open": open_, "delay": delay, "gate": gate, "delete": delete}
    cmd, args = (sys.argv[1:2] or [""])[0], sys.argv[2:]
    con = psycopg2.connect(os.environ["POSTGRES_DSN"])
    if cmd in cmds:
        with con, con.cursor() as cur:
            cmds[cmd](cur, *args)
    elif cmd == "run":
        end = time.time() + 60 * float(args[0] if args else 5)
        while time.time() < end:
            with con, con.cursor() as cur:
                closed = one(cur, "SELECT runway_id FROM runway_status WHERE status <> 'OPEN' LIMIT 1")
                pick = random.choices(["gate", "delay", "runway", "delete"], [5, 2, 2, 1])[0]
                if pick != "runway":
                    cmds[pick](cur)
                elif closed:
                    open_(cur, closed[0])
                elif runway := one(cur, "SELECT runway_id FROM runway_slots ORDER BY random() LIMIT 1"):
                    close(cur, runway[0])
            time.sleep(random.uniform(3, 10))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
