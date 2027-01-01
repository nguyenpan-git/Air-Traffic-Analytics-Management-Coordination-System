"""Traffic rules. DataFrames in, DataFrames out, no I/O, so tests can run them on literals."""
import math

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SEPARATION_S = 120            # minimum spacing on one runway
CAPACITY_PER_RUNWAY = 8       # arrivals one open runway can take per CONGESTION_MIN minutes (demo value)
CONGESTION_MIN = 15
SLOT_HORIZON_MIN = 60         # a closed runway only matters for slots this close
MIN_SLOPE_M_PER_KM = 40       # a 3 degree descent is 52 m per km; far below that the aircraft lands somewhere nearer
MIN_APPROACH_MS = 60          # airliners approach at 65 m/s or more; slower ones are small aircraft bound for local airfields
ALERT_COLS = ["alert_key", "alert_type", "severity", "airport", "runway_id", "callsign", "source", "message"]


def distance_km(lat1, lon1, lat2, lon2):
    """Haversine, on columns."""
    dlat, dlon = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(dlon / 2), 2)
    return 2 * 6371.0 * F.asin(F.sqrt(a))


def bearing(lat1, lon1, lat2, lon2):
    y = F.sin(F.radians(lon2 - lon1)) * F.cos(F.radians(lat2))
    x = (F.cos(F.radians(lat1)) * F.sin(F.radians(lat2))
         - F.sin(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.cos(F.radians(lon2 - lon1)))
    return F.pmod(F.degrees(F.atan2(y, x)) + 360, F.lit(360.0))


def angle_diff(a, b):
    return F.abs(F.pmod(a - b + 540, F.lit(360.0)) - 180)


def enrich(states, airports):
    """Distance to the monitored airport, inbound flag and dynamic ETA (straight line, current ground speed)."""
    a = F.broadcast(airports.select(F.col("icao").alias("airport"), F.col("latitude").alias("a_lat"),
                                    F.col("longitude").alias("a_lon")))
    d = states.join(a, "airport").withColumn("distance_km", distance_km(F.col("latitude"), F.col("longitude"),
                                                                        F.col("a_lat"), F.col("a_lon")))
    heading_off = angle_diff(F.col("true_track"), bearing(F.col("latitude"), F.col("longitude"),
                                                          F.col("a_lat"), F.col("a_lon")))
    inbound = (~F.col("on_ground") & (F.col("distance_km") <= 100) & (heading_off < 60)
               & (F.col("vertical_rate") <= 0.5) & (F.col("altitude_m") < 6000) & (F.col("velocity_ms") > MIN_APPROACH_MS)
               & (F.col("altitude_m") > MIN_SLOPE_M_PER_KM * (F.col("distance_km") - 10)))
    d = d.withColumn("inbound", F.coalesce(inbound, F.lit(False)))
    eta = F.timestamp_seconds(F.unix_timestamp("event_ts") + F.col("distance_km") * 1000 / F.col("velocity_ms"))
    return d.withColumn("eta", F.when(F.col("inbound"), eta)).drop("a_lat", "a_lon")


def _alert(df, kind, severity, key, runway, callsign, source, message):
    return df.select(F.concat_ws("|", F.lit(kind), *key).alias("alert_key"), F.lit(kind).alias("alert_type"),
                     F.lit(severity).alias("severity"), F.col("airport"), runway.cast("string").alias("runway_id"),
                     callsign.cast("string").alias("callsign"), source.alias("source"), message.alias("message"))


def _close_pairs(df, time_col):
    """Neighbours on the same runway closer than SEPARATION_S."""
    w = Window.partitionBy("runway_id").orderBy(time_col, "callsign")
    gap = F.unix_timestamp(time_col) - F.unix_timestamp(F.lag(time_col).over(w))
    return (df.withColumn("prev", F.lag("callsign").over(w)).withColumn("gap", gap)
            .where(F.col("gap") < SEPARATION_S))


def operational_alerts(positions, slots, flights, runways, now):
    """Alerts that depend on aircraft positions (ADS-B) and ground state (CDC) together."""
    now = F.lit(now).cast("timestamp")
    active = flights.where(~F.col("status").isin("CANCELLED", "LANDED")).select("flight_id")
    upcoming = (slots.join(active, "flight_id")
                .withColumn("airport", F.substring("runway_id", 1, 4))
                .where((F.col("slot_type") == "ARRIVAL") & (F.col("allocated_slot_time") >= now)
                       & (F.col("allocated_slot_time") <= now + F.expr(f"INTERVAL {SLOT_HORIZON_MIN} MINUTES"))))
    pos = positions.select("callsign", "airport", "distance_km", "inbound", "eta", F.col("source").alias("pos_source"))
    slot_pos = upcoming.join(pos, ["callsign", "airport"], "left")
    src = F.coalesce(F.col("pos_source"), F.lit("simulated-ops"))
    where = (F.when(F.col("distance_km").isNull(), "không có trên radar")
             .otherwise(F.format_string("cách %.0f km", F.col("distance_km"))))
    closed = _alert(
        slot_pos.join(runways.where("status <> 'OPEN'").select("runway_id", "status", "reason"), "runway_id"),
        "RUNWAY_UNAVAILABLE", "HIGH", [F.col("runway_id"), F.col("callsign")], F.col("runway_id"), F.col("callsign"), src,
        F.concat(F.lit("Đường băng "), "runway_id", F.lit(" "), "status", F.lit(": chuyến "), "callsign", F.lit(" ("), where,
                 F.lit(") có slot "), F.date_format("allocated_slot_time", "HH:mm:ss"), F.lit(" UTC")))
    slot_conflict = _alert(
        _close_pairs(upcoming, "allocated_slot_time"), "SLOT_CONFLICT", "HIGH",
        [F.col("runway_id"), F.col("prev"), F.col("callsign")], F.col("runway_id"), F.col("callsign"), F.lit("simulated-ops"),
        F.format_string("Slot của %s và %s trên %s cách nhau %d giây (< " + str(SEPARATION_S) + ")",
                        "prev", "callsign", "runway_id", "gap"))
    eta_conflict = _alert(
        _close_pairs(slot_pos.where("inbound AND eta IS NOT NULL"), "eta"), "ETA_CONFLICT", "MEDIUM",
        [F.col("runway_id"), F.array_join(F.sort_array(F.array("prev", "callsign")), "/")],
        F.col("runway_id"), F.col("callsign"), src,
        F.format_string("ETA của %s và %s vào %s cách nhau %d giây (< " + str(SEPARATION_S) + ")",
                        "prev", "callsign", "runway_id", "gap"))
    # Dynamic threshold: closing runways lowers it. Every runway has two ends, hence / 2.
    capacity = (runways.groupBy(F.col("airport_icao").alias("airport"))
                .agg((F.sum(F.when(F.col("status") == "OPEN", 1).otherwise(0)) / 2 * CAPACITY_PER_RUNWAY).alias("capacity")))
    arriving = (positions.where((F.col("source") != "synthetic") & F.col("inbound") & (F.col("eta") <= now + F.expr(f"INTERVAL {CONGESTION_MIN} MINUTES")))
                .groupBy("airport").agg(F.count("*").alias("n"), F.max("source").alias("source")))
    congestion = _alert(
        arriving.join(capacity, "airport").where("n > capacity"), "CONGESTION", "MEDIUM", [F.col("airport")],
        F.lit(None), F.lit(None), F.col("source"),
        F.format_string(f"%s: %d máy bay sẽ đến trong {CONGESTION_MIN} phút, năng lực hiện tại %.0f",
                        "airport", "n", "capacity"))
    return closed.unionByName(slot_conflict).unionByName(eta_conflict).unionByName(congestion)


def is_holding(points):
    """points: (epoch_s, lat, lon, track, vertical_rate, altitude_m) of one aircraft inside one window.

    Holding = at least one full turn in one direction, level, long enough, and staying in a small area.
    The net signed turn and the area limit reject S-shaped arrival routes.
    """
    pts = sorted(p for p in points if all(v is not None for v in p))
    if len(pts) < 8 or pts[-1][0] - pts[0][0] < 180:
        return False
    turn = sum((b[3] - a[3] + 540) % 360 - 180 for a, b in zip(pts, pts[1:]))
    level = sum(abs(p[4]) for p in pts) / len(pts) < 1.5
    clat, clon = sum(p[1] for p in pts) / len(pts), sum(p[2] for p in pts) / len(pts)
    radius = max(math.hypot((p[1] - clat) * 111, (p[2] - clon) * 111 * math.cos(math.radians(clat))) for p in pts)
    return abs(turn) >= 330 and level and radius <= 25 and min(p[5] for p in pts) > 600
