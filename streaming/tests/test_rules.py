"""Run: docker compose run --rm spark /app/streaming/tests/test_rules.py"""
import json
import math
import sys
from datetime import datetime, timedelta

sys.path.insert(0, "/app/streaming")
import rules
import stream
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

NOW = datetime(2026, 1, 1, 12, 0, 0)
at = lambda **kw: NOW + timedelta(**kw)


def racetrack(n=60, turn=1, vr=0.0):
    return [(i * 10, 40 + .05 * math.cos(i / 24 * 2 * math.pi), -73 + .05 * math.sin(i / 24 * 2 * math.pi),
             (turn * i * 15) % 360, vr, 3000.0) for i in range(n)]


def test_holding():
    assert rules.is_holding(racetrack())
    assert rules.is_holding(racetrack(turn=-1)), "left-hand holds count too"
    assert not rules.is_holding(racetrack(vr=-8.0)), "descending spiral"
    assert not rules.is_holding([(i * 10, 40 + i * .01, -73.0, 90 + 80 * (-1) ** (i // 5), 0.0, 3000.0) for i in range(60)]), "S-turns"
    assert not rules.is_holding(racetrack(5)), "too few points"
    assert not rules.is_holding([p[:3] + (None,) + p[4:] for p in racetrack()]), "missing track"


def test_geo(spark):
    d = spark.range(1).select(rules.distance_km(F.lit(40.6398), F.lit(-73.7789), F.lit(33.9425), F.lit(-118.4081)).alias("km"),
                              rules.bearing(F.lit(0.0), F.lit(0.0), F.lit(0.0), F.lit(1.0)).alias("b"),
                              rules.angle_diff(F.lit(350.0), F.lit(10.0)).alias("diff")).first()
    assert abs(d.km - 3974) < 10 and abs(d.b - 90) < .01 and abs(d["diff"] - 20) < .01, d


def test_inbound(spark):
    airports = spark.createDataFrame([("KSAN", 32.7336, -117.1897)], "icao string, latitude double, longitude double")
    # name, km east of the airport, altitude, track, climb rate, speed
    cases = [("glide", 40, 2000.0, 270.0, -4.0, 100.0), ("final", 8, 300.0, 270.0, -4.0, 70.0), ("low_far", 40, 1000.0, 270.0, -4.0, 100.0),
             ("away", 40, 2000.0, 90.0, -4.0, 100.0), ("climbing", 40, 2000.0, 270.0, 5.0, 100.0), ("small", 8, 300.0, 270.0, -2.0, 45.0)]
    states = spark.createDataFrame([(n, "KSAN", 32.7336, -117.1897 + km / 93.6, alt, speed, track, vr, False, NOW) for n, km, alt, track, vr, speed in cases],
                                   "callsign string, airport string, latitude double, longitude double, altitude_m double, velocity_ms double, "
                                   "true_track double, vertical_rate double, on_ground boolean, event_ts timestamp")
    got = {r.callsign for r in rules.enrich(states, airports).where("inbound").collect()}
    assert got == {"glide", "final"}, got


def alerts(spark, runway="OPEN", second_slot=300, etas=(300, 900), status="EN_ROUTE", extra=0, extra_source="t", text=False, gone=False):
    pos = [("AAA1", "KJFK", 40.0, True, at(seconds=etas[0]), "t"), ("BBB2", "KJFK", 60.0, True, at(seconds=etas[1]), "t")]
    pos += [(f"X{i}", "KJFK", 50.0, True, at(minutes=5), extra_source) for i in range(extra)]
    positions = spark.createDataFrame(pos, "callsign string, airport string, distance_km double, inbound boolean, eta timestamp, source string")
    if gone:
        positions = positions.where("callsign <> 'AAA1'")
    slots = spark.createDataFrame([("f1", "AAA1", "KJFK_04L", "ARRIVAL", at(minutes=10)),
                                   ("f2", "BBB2", "KJFK_04L", "ARRIVAL", at(minutes=10, seconds=second_slot)),
                                   ("f1", "OLD", "KJFK_04L", "ARRIVAL", at(minutes=-5))],
                                  "flight_id string, callsign string, runway_id string, slot_type string, allocated_slot_time timestamp")
    flights = spark.createDataFrame([("f1", "EN_ROUTE"), ("f2", status)], "flight_id string, status string")
    runways = spark.createDataFrame([("KJFK_04L", "KJFK", runway, None), ("KJFK_22R", "KJFK", "OPEN", None)],
                                    "runway_id string, airport_icao string, status string, reason string")
    out = rules.operational_alerts(positions, slots, flights, runways, NOW.strftime("%Y-%m-%d %H:%M:%S")).collect()
    assert all(a.message and a.source for a in out)
    if text:
        return " ".join(a.message for a in out)
    return sorted((a.alert_type, a.callsign) for a in out)


def test_alerts(spark):
    assert alerts(spark) == []
    assert alerts(spark, runway="CLOSED") == [("RUNWAY_UNAVAILABLE", "AAA1"), ("RUNWAY_UNAVAILABLE", "BBB2")]
    assert alerts(spark, second_slot=119) == [("SLOT_CONFLICT", "BBB2")]
    assert alerts(spark, second_slot=120) == []
    assert alerts(spark, second_slot=60, status="CANCELLED") == []
    assert alerts(spark, etas=(300, 360)) == [("ETA_CONFLICT", "BBB2")]
    assert alerts(spark, extra=7) == [("CONGESTION", None)]        # 9 arrivals > 1 runway * 8
    assert alerts(spark, extra=7, extra_source="synthetic") == [], "test aircraft must not count as traffic"
    assert "AAA1 (không có trên radar)" in alerts(spark, runway="CLOSED", text=True, gone=True)
    assert "cách 40 km" in alerts(spark, runway="CLOSED", text=True)
    assert ("CONGESTION", None) in alerts(spark, extra=3, runway="CLOSED")  # 5 arrivals > half a runway * 8


def test_parse(spark):
    good = dict(icao24="ABC", callsign="dal12 ", last_contact=1, latitude=1.0, longitude=2.0, airport="KJFK", velocity=1.0)
    recs = [good, dict(good, latitude=None), dict(good, latitude=123.0), dict(good, icao24=None), dict(good, velocity=-5)]
    rows = [("adsb-events", json.dumps(r)) for r in recs] + [("adsb-events", "not json"), ("other", "{}")]
    out = stream.parse_adsb(spark.createDataFrame(rows, "topic string, value string")).collect()
    assert [r.reject_reason for r in out] == [None, "missing position", "position out of range", "missing key",
                                              "velocity out of range", "missing key"], out
    assert (out[0].icao24, out[0].callsign, out[0].airline_icao, out[0].on_ground) == ("abc", "DAL12", "DAL", False)


if __name__ == "__main__":
    spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").getOrCreate()
    test_holding(); test_geo(spark); test_inbound(spark); test_alerts(spark); test_parse(spark)
    print("ALL RULE TESTS PASSED")
