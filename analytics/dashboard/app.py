"""Live radar, alerts and historical performance."""
import csv
import os

import numpy as np
import pandas as pd
import psycopg2
import pydeck as pdk
import streamlit as st
import trino

KINDS = {"RUNWAY_UNAVAILABLE": "Đường băng đóng", "SLOT_CONFLICT": "Trùng slot", "ETA_CONFLICT": "Xung đột ETA",
         "CONGESTION": "Ùn tắc", "HOLDING_PATTERN": "Bay vòng chờ"}

st.set_page_config("Giám sát không phận", "✈️", layout="wide")
st.title("Giám sát và mô phỏng cảnh báo không lưu")
st.caption("Đồ án học tập, không dùng cho điều hành bay thật. Vị trí máy bay: OpenSky. Lịch, slot, đường băng, cửa: giả lập.")


@st.cache_data
def load_airports():
    codes = list(dict.fromkeys(r.split("_")[0] for r in os.environ["ARRIVAL_RUNWAYS"].split(",")))
    with open("/app/reference/airports.csv", encoding="utf-8") as f:
        found = {r["ident"]: (float(r["latitude_deg"]), float(r["longitude_deg"])) for r in csv.DictReader(f) if r["ident"] in codes}
    return {c: found[c] for c in codes}


AIRPORTS = load_airports()


def pg(sql, *args):
    con = psycopg2.connect(os.environ["POSTGRES_DSN"])
    try:
        with con.cursor() as cur:
            cur.execute(sql, args)
            return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    finally:
        con.close()


@st.cache_data(ttl=600, show_spinner="Đang truy vấn Trino...")
def lake(sql):
    cur = trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=8080, user="dashboard", catalog="lake", schema="gold").cursor()
    cur.execute(sql)
    return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


@st.fragment(run_every=5)
def live():
    airport = st.segmented_control("Sân bay", list(AIRPORTS), default=next(iter(AIRPORTS))) or next(iter(AIRPORTS))
    pos = pg("""SELECT icao24, coalesce(callsign, icao24) AS callsign, latitude, longitude, altitude_m, velocity_ms, true_track,
        distance_km, inbound, eta, event_ts, source FROM serving.aircraft_latest
        WHERE airport = %s AND event_ts > now() - interval '2 minutes'""", airport)
    alerts = pg("""SELECT alert_type, severity, message, source, first_seen FROM serving.alerts
        WHERE airport = %s AND resolved_at IS NULL ORDER BY severity = 'HIGH' DESC, first_seen DESC""", airport)
    density = pg("""SELECT window_end, aircraft_50km AS "Trong 50 km", aircraft_100km AS "Trong 100 km" FROM serving.tma_density
        WHERE airport = %s AND window_end BETWEEN now() - interval '1 hour' AND now() ORDER BY 1""", airport)
    age = (pd.Timestamp.now("UTC") - pos.event_ts.max()).total_seconds() if len(pos) else None
    for col, (label, value) in zip(st.columns(4), {
            "Máy bay đang theo dõi": len(pos), "Đang tiếp cận": int(pos.inbound.sum()) if len(pos) else 0,
            "Cảnh báo đang mở": len(alerts), "Độ trễ dữ liệu": f"{age:.0f} giây" if age is not None else "không có dữ liệu"}.items()):
        col.metric(label, value)
    left, right = st.columns(2)
    with left:
        if len(pos):
            pos["color"] = [[230, 120, 30] if i else [40, 120, 210] for i in pos.inbound]
            pos["alt"], pos["kmh"] = pos.altitude_m.round(), (pos.velocity_ms * 3.6).round()
            # Heading line = where the aircraft is one minute from now
            rad, km = np.radians(pos.true_track.fillna(0).astype(float)), pos.velocity_ms.fillna(0).astype(float) * 0.06
            pos["lat2"] = pos.latitude + km * np.cos(rad) / 111
            pos["lon2"] = pos.longitude + km * np.sin(rad) / (111 * np.cos(np.radians(pos.latitude)))
            pos["distance_km"] = pos.distance_km.round()
            lat, lon = AIRPORTS[airport]
            ring = pd.DataFrame({"lat": [lat, lat], "lon": [lon, lon], "r": [50000, 100000]})
            points = pos.drop(columns=["eta", "event_ts"]).fillna(0)
            layers = [
                pdk.Layer("ScatterplotLayer", ring, get_position="[lon, lat]", get_radius="r", filled=False, stroked=True,
                          get_line_color=[130, 130, 130], line_width_min_pixels=1),
                pdk.Layer("LineLayer", points, get_source_position="[longitude, latitude]", get_target_position="[lon2, lat2]",
                          get_color="color", get_width=2),
                pdk.Layer("ScatterplotLayer", points, get_position="[longitude, latitude]", get_fill_color="color",
                          get_radius=1, radius_min_pixels=5, radius_max_pixels=5, pickable=True)]
            st.pydeck_chart(pdk.Deck(layers, initial_view_state=pdk.ViewState(latitude=lat, longitude=lon, zoom=7.2), map_style=None,
                                     tooltip={"text": "{callsign}\n{alt} m, {kmh} km/h\ncách sân bay {distance_km} km\n{source}"}),
                            key=f"radar-{airport}")
            st.caption("Cam: đang tiếp cận. Xanh: máy bay khác. Vạch: hướng bay trong 1 phút tới. Vòng tròn: 50 km và 100 km. Nguồn: " + ", ".join(sorted(pos.source.unique())))
        else:
            st.info("Chưa có vị trí trong 2 phút gần đây. Kiểm tra producer và spark-stream.")
    with right:
        st.subheader("Cảnh báo đang mở")
        if len(alerts):
            alerts["alert_type"] = alerts.alert_type.map(KINDS)
            st.dataframe(alerts, hide_index=True, column_config={
                "alert_type": "Loại", "severity": "Mức", "message": st.column_config.TextColumn("Nội dung", width="large"),
                "source": "Nguồn", "first_seen": st.column_config.DatetimeColumn("Từ lúc (UTC)", format="HH:mm:ss")})
        else:
            st.success("Không có cảnh báo")
        st.subheader("Mật độ, cửa sổ trượt 10 phút")
        if len(density):
            density["window_end"] = density.window_end.dt.tz_localize(None)  # show UTC, not browser time
            st.line_chart(density, x="window_end", x_label="Kết thúc cửa sổ (UTC)")
    st.subheader("Trạng thái mặt đất (CDC)")
    a, b = st.columns(2)
    a.dataframe(pg("SELECT runway_id, status, reason, updated_at FROM runway_status WHERE airport_icao = %s ORDER BY status = 'OPEN', 1", airport), hide_index=True)
    b.dataframe(pg("""SELECT s.callsign, s.runway_id, s.allocated_slot_time, s.slot_status, f.status AS flight_status, g.gate_code
        FROM runway_slots s JOIN flight_schedules f USING (flight_id) LEFT JOIN gate_assignments g USING (flight_id)
        WHERE f.dest_icao = %s AND s.allocated_slot_time > now() ORDER BY 3""", airport), hide_index=True)


def history():
    try:
        k = lake("""SELECT min(flight_date) a, max(flight_date) b, count(*) n, avg(CAST(on_time AS integer) * 1e0) otp,
            avg(CAST(cancelled AS integer) * 1e0) c, avg(greatest(arr_delay_min, 0)) d FROM fact_historical_flights""").iloc[0]
    except Exception as e:
        return st.info(f"Chưa có dữ liệu Gold hoặc Trino chưa chạy ({type(e).__name__}). Chạy DAG ingest_bts trước.")
    st.caption(f"BTS, chuyến nội địa Mỹ, {k.a} đến {k.b}. Đúng giờ = đến trễ dưới 15 phút, không tính chuyến hủy và chuyển hướng.")
    for col, (label, value) in zip(st.columns(4), {"Số chuyến": f"{k.n:,}", "Đúng giờ (OTP)": f"{k.otp:.1%}", "Tỷ lệ hủy": f"{k.c:.2%}",
                                                    "Trễ đến trung bình": f"{k.d:.1f} phút"}.items()):
        col.metric(label, value)
    a, b = st.columns(2)
    a.subheader("OTP theo hãng (%)")
    a.bar_chart(lake("""SELECT a.airline_name "Hãng", 100 * avg(CAST(on_time AS integer) * 1e0) "OTP" FROM fact_historical_flights f
        JOIN dim_airlines a USING (airline_key) GROUP BY 1"""), x="Hãng", y="OTP", horizontal=True, sort="-OTP")
    b.subheader("OTP theo giờ khởi hành (%)")
    b.line_chart(lake("""SELECT scheduled_departure_hour "Giờ địa phương", 100 * avg(CAST(on_time AS integer) * 1e0) "OTP"
        FROM fact_historical_flights GROUP BY 1 HAVING count(*) > 500 ORDER BY 1"""), x="Giờ địa phương", y="OTP")
    a.subheader("Nguyên nhân trễ (nghìn giờ)")
    a.bar_chart(lake("""SELECT cause "Nguyên nhân", sum(m) / 60000 "Nghìn giờ" FROM fact_historical_flights CROSS JOIN UNNEST(
        ARRAY['Hãng bay', 'Thời tiết', 'Không lưu (NAS)', 'An ninh', 'Máy bay đến trễ'],
        ARRAY[carrier_delay_min, weather_delay_min, nas_delay_min, security_delay_min, late_aircraft_delay_min]) AS t(cause, m)
        GROUP BY 1"""), x="Nguyên nhân", y="Nghìn giờ", horizontal=True, sort="-Nghìn giờ")
    b.subheader("Trễ dây chuyền theo giờ (phút mỗi chuyến)")
    b.line_chart(lake("""SELECT scheduled_departure_hour "Giờ địa phương", avg(propagated_delay_min) "Trễ từ chặng trước"
        FROM fact_historical_flights WHERE NOT cancelled GROUP BY 1 HAVING count(*) > 500 ORDER BY 1"""),
                 x="Giờ địa phương", y="Trễ từ chặng trước")


def quality():
    st.caption("Lần chạy gần nhất của mỗi cổng. Lỗi chặn (blocking) sẽ dừng việc xuất bản sang Gold.")
    st.dataframe(pg("""SELECT gate, check_name, passed, blocking, details, run_at FROM serving.dq_results d
        WHERE run_at = (SELECT max(run_at) FROM serving.dq_results WHERE gate = d.gate) ORDER BY passed, gate, check_name"""), hide_index=True)


tab_live, tab_history, tab_dq = st.tabs(["Radar trực tiếp", "Hiệu suất lịch sử", "Chất lượng dữ liệu"])
with tab_live:
    live()
with tab_history:
    history()
with tab_dq:
    quality()
