"""Live radar, alerts and historical performance."""
import base64
import csv
import gzip
import json
import os
import re

import altair as alt
import pandas as pd
import psycopg2
import pydeck as pdk
import streamlit as st
import trino

SEVERITY = {"HIGH": ("red", ":material/emergency_home:", "Nghiêm trọng"), "MEDIUM": ("orange", ":material/warning:", "Cần chú ý"),
            "LOW": ("blue", ":material/info:", "Theo dõi")}
KINDS = {  # alert type -> incident title, what its alerts count
    "RUNWAY_UNAVAILABLE": ("Đường băng {place} đang đóng", "chuyến bị ảnh hưởng"),
    "SLOT_CONFLICT": ("Trùng slot trên {place}", "cặp chuyến cách nhau dưới 2 phút"),
    "ETA_CONFLICT": ("Giờ đến quá sát nhau tại {place}", "cặp máy bay cách nhau dưới 2 phút"),
    "CONGESTION": ("Ùn tắc tại {place}", "cảnh báo"),
    "HOLDING_PATTERN": ("Bay vòng chờ gần {place}", "máy bay")}
TIMEZONES = {"KSAN": "America/Los_Angeles", "KLAX": "America/Los_Angeles", "KJFK": "America/New_York"}  # others show UTC
BLUE, ORANGE, RED, GRAY = [57, 135, 229], [217, 89, 38], [220, 60, 61], [130, 140, 150]
PLANE = {"width": 64, "height": 64, "mask": True, "url": "data:image/svg+xml;base64," + base64.b64encode(
    b'<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 24 24"><path d="M21 16v-2l-8-5V3.5a1.5 1.5 0 0 0-3 0V9'
    b'l-8 5v2l8-2.5V19l-2 1.5V22l3.5-1 3.5 1v-1.5L13 19v-5.5z"/></svg>').decode()}

st.set_page_config("Giám sát không phận", "✈️", layout="wide")
st.html("<style>.block-container{padding-top:2rem;padding-bottom:2rem}</style>")
st.title("Giám sát và mô phỏng cảnh báo không lưu")
st.caption("Đồ án học tập, không dùng cho điều hành bay thật. Vị trí máy bay: OpenSky. Lịch, slot, đường băng, cửa: giả lập.")


def rows(name):
    with open(f"/app/reference/{name}", encoding="utf-8") as f:
        yield from csv.DictReader(f)


@st.cache_data
def load_reference():
    codes = list(dict.fromkeys(r.split("_")[0] for r in os.environ["ARRIVAL_RUNWAYS"].split(",")))
    found = {r["ident"]: r for r in rows("airports.csv") if r["ident"] in codes}
    airports = {c: (float(found[c]["latitude_deg"]), float(found[c]["longitude_deg"]), found[c]["municipality"]) for c in codes}
    strips = pd.DataFrame([{"airport": r["airport_ident"], "ends": [f"{r['airport_ident']}_{r[e + '_ident']}" for e in ("le", "he")],
                            "path": [[float(r[e + "_longitude_deg"]), float(r[e + "_latitude_deg"])] for e in ("le", "he")]}
                           for r in rows("runways.csv") if r["airport_ident"] in codes and r["closed"] == "0" and r["he_latitude_deg"]])
    with open("/app/reference/airlines.dat", encoding="utf-8") as f:  # id, name, alias, iata, icao, callsign, country, active
        airlines = {r[4]: r[1] for r in sorted(csv.reader(f), key=lambda r: r[7] == "Y") if len(r[4]) == 3}
    with open("/app/seeds/airline_corrections.csv", encoding="utf-8") as f:
        airlines.update({r["icao"]: r["name"] for r in csv.DictReader(f)})
    with gzip.open("/app/reference/aircraft.csv.gz", "rt", encoding="utf-8") as f:
        types = {r["icao24"]: f"{r['manufacturer']} {r['model']}" for r in csv.DictReader(f)}
    with open("/app/reference/airspace.geojson", encoding="utf-8") as f:
        areas = [a for a in json.load(f)["features"] if a["properties"]["kind"] == "FIR" or a["properties"]["ident"] in codes]
    return airports, strips, airlines, types, areas


AIRPORTS, STRIPS, AIRLINES, AIRCRAFT, AIRSPACE = load_reference()


def pg(sql, *args):
    con = psycopg2.connect(os.environ["POSTGRES_DSN"])
    try:
        with con.cursor() as cur:
            cur.execute(sql, args)
            return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    finally:
        con.close()


@st.cache_data(ttl=600, show_spinner="Đang truy vấn Trino...")
def lake(sql, *args):
    cur = trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=8080, user="dashboard", catalog="lake", schema="gold").cursor()
    cur.execute(sql, list(args) or None)
    return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


def local(times, airport):
    """UTC -> wall clock of the airport, without zone so that the browser does not shift it again."""
    return pd.to_datetime(times, utc=True).dt.tz_convert(TIMEZONES.get(airport, "UTC")).dt.tz_localize(None)


def incidents(alerts):
    """One incident per type and place: a closed runway raises one alert per flight, people need to see one event."""
    out = []
    for (kind, airport, runway), a in alerts.groupby(["alert_type", "airport", alerts.runway_id.fillna("")], sort=False):
        title, unit = KINDS[kind]
        involved = {part for key in a.alert_key for part in re.split(r"[|/]", key)[2:]} | set(a.callsign.dropna())
        out.append(dict(key=f"{kind}|{runway or airport}", kind=kind, airport=airport, runway=runway, severity=a.severity.iloc[0],
                        title=title.format(place=runway or airport), count=f"{len(a)} {unit}", since=a.first_seen.min(),
                        involved=involved, messages=sorted(a.message)))
    return sorted(out, key=lambda i: (list(SEVERITY).index(i["severity"]), -i["since"].timestamp()))


def open_alerts():
    return pg("""SELECT alert_key, alert_type, severity, airport, runway_id, callsign, first_seen,
        message || CASE WHEN source = 'synthetic' THEN ' (máy bay giả lập)' ELSE '' END AS message
        FROM serving.alerts WHERE resolved_at IS NULL""")


def load_slots(airport):
    return pg("""SELECT s.callsign, s.runway_id, s.allocated_slot_time AS slot, s.slot_status, r.status AS runway_status, r.reason, g.gate_code
        FROM runway_slots s JOIN flight_schedules f USING (flight_id) JOIN runway_status r USING (runway_id)
        LEFT JOIN gate_assignments g USING (flight_id)
        WHERE f.dest_icao = %s AND s.allocated_slot_time > now() ORDER BY 3""", airport)


def incident_details(i, slots):
    if i["kind"] == "RUNWAY_UNAVAILABLE":
        hit = slots[(slots.runway_id == i["runway"]) & slots.callsign.isin(i["involved"])]
        if len(hit):
            st.dataframe(pd.DataFrame({"Chuyến": hit.callsign, "Hãng": hit.callsign.str[:3].map(AIRLINES), "Slot": local(hit.slot, i["airport"]),
                                       "Cửa": hit.gate_code}), hide_index=True, column_config={"Slot": st.column_config.DatetimeColumn(format="HH:mm")})
            return
    for m in i["messages"]:
        st.text(m)


def incident_card(i, slots):
    color, icon, label = SEVERITY[i["severity"]]
    with st.container(border=True):
        st.badge(label, icon=icon, color=color)
        since = local(pd.Series([i["since"]]), i["airport"]).iloc[0]
        st.markdown(f"**{i['title']}**  \n{i['count']} · từ {since:%H:%M:%S}")
        with st.expander("Xem chi tiết"):
            incident_details(i, slots)


@st.dialog("Cảnh báo mới", icon=":material/emergency_home:")
def alert_dialog(keys):
    """Opened by the main script, not by the live fragment, so the 5 s refresh does not close it."""
    found = [i for i in incidents(open_alerts()) if i["key"] in keys]
    if not found:
        st.success("Cảnh báo này đã được giải quyết.")
    for i in found:
        slots = load_slots(i["airport"])
        reason = slots.loc[slots.runway_id == i["runway"], "reason"].dropna()
        st.error(f"**{i['title']}**", icon=SEVERITY[i["severity"]][1])
        st.markdown(f"**{i['count']}** tại {AIRPORTS[i['airport']][2]} ({i['airport']})" + (f" · lý do: {reason.iloc[0]}" if len(reason) else ""))
        incident_details(i, slots)
    if st.button("Đã rõ", type="primary", width="stretch"):
        st.rerun()


def radar(airport, pos, involved, closed):
    lat, lon, _ = AIRPORTS[airport]
    p = pos.drop(columns=["eta", "event_ts"]).copy()
    p["alerted"] = p.callsign.isin(involved)
    p["color"] = [ORANGE if i else BLUE for i in p.inbound]
    p["angle"] = -p.true_track.fillna(0).astype(float)  # deck.gl turns counter-clockwise
    p["icon"] = [PLANE] * len(p)
    p["airline"] = p.callsign.str[:3].map(AIRLINES).fillna("")
    p["type"] = ("\n" + p.icao24.map(AIRCRAFT)).fillna("")
    p["alt"], p["kmh"], p["distance_km"] = p.altitude_m.round(), (p.velocity_ms * 3.6).round(), p.distance_km.round()
    p["note"] = [("Đang bị cảnh báo" if a else "") + (" (máy bay giả lập)" if s == "synthetic" else "") for a, s in zip(p.alerted, p.source)]
    p = p.fillna({c: 0 for c in p.select_dtypes("number").columns})
    strips = STRIPS[STRIPS.airport == airport].copy()
    strips["color"] = [RED if closed & set(e) else [225, 232, 240] for e in strips.ends]
    here = pd.DataFrame([{"lat": lat, "lon": lon, "name": airport, "color": RED if closed else GRAY}])
    rings = pd.DataFrame({"lat": [lat] * 2, "lon": [lon] * 2, "r": [50000, 100000]})
    outline = lambda kind, fill, line: pdk.Layer("GeoJsonLayer", [a for a in AIRSPACE if a["properties"]["kind"] == kind], filled=kind == "TMA",
                                                 get_fill_color=fill, get_line_color=line, line_width_min_pixels=1)
    layers = [
        outline("TMA", [144, 133, 233, 14], [144, 133, 233, 90]), outline("FIR", [0, 0, 0, 0], [25, 158, 112, 200]),
        pdk.Layer("ScatterplotLayer", rings, get_position="[lon, lat]", get_radius="r", filled=False, stroked=True,
                  get_line_color=[90, 105, 120], line_width_min_pixels=1),
        pdk.Layer("ScatterplotLayer", here, get_position="[lon, lat]", get_radius=6000, filled=False, stroked=True,
                  get_line_color="color", line_width_min_pixels=2),
        pdk.Layer("ScatterplotLayer", p[p.on_ground], get_position="[longitude, latitude]", get_radius=1, radius_min_pixels=2, radius_max_pixels=2,
                  get_fill_color=GRAY),
        pdk.Layer("PathLayer", strips, get_path="path", get_color="color", width_min_pixels=4),
        pdk.Layer("TextLayer", here, get_position="[lon, lat]", get_text="name", get_size=14, get_color=[232, 237, 242], get_pixel_offset=[0, 28]),
        pdk.Layer("ScatterplotLayer", p[p.alerted], get_position="[longitude, latitude]", get_radius=1, radius_min_pixels=15, radius_max_pixels=15,
                  filled=False, stroked=True, get_line_color=RED, line_width_min_pixels=2),
        pdk.Layer("IconLayer", p[~p.on_ground], get_position="[longitude, latitude]", get_icon="icon", get_size=24, get_angle="angle", get_color="color", pickable=True)]
    st.pydeck_chart(pdk.Deck(layers, initial_view_state=pdk.ViewState(latitude=lat, longitude=lon, zoom=7.45), map_style=None,
                             tooltip={"text": "{callsign} {airline}{type}\n{alt} m, {kmh} km/h\nCách sân bay {distance_km} km\n{note}"}),
                    height=600, key=f"radar-{airport}")
    st.caption(":orange[✈] đang tiếp cận · :blue[✈] máy bay khác · :gray[•] trên mặt đất · :red[◯] đang bị cảnh báo · :red[━] đường băng đóng · vòng xám: 50 km và 100 km · "
               ":violet[▱] vùng tiếp cận TMA (Class B) · :green[━] ranh giới FIR (trung tâm ZLA)")


def arrivals(airport, pos, slots, alerts):
    st.subheader("Sắp đến")
    p = pos[pos.inbound & (pos.source != "synthetic") & pos.eta.notna()]
    if p.empty:
        return st.info("Chưa có máy bay nào đang tiếp cận.")
    p = p.merge(slots.drop_duplicates("callsign"), on="callsign", how="left").sort_values("eta")
    pairs = {c for i in alerts if i["kind"] in ("SLOT_CONFLICT", "ETA_CONFLICT") for c in i["involved"]}
    state = ["🔴 Đường băng đóng" if pd.notna(r) and r != "OPEN" else "🟠 Quá sát chuyến khác" if c in pairs else "🟢 Bình thường"
             for c, r in zip(p.callsign, p.runway_status)]
    minutes = (pd.to_datetime(p.eta, utc=True) - pd.Timestamp.now("UTC")).dt.total_seconds() / 60
    st.dataframe(pd.DataFrame({
        "Tình trạng": state, "Chuyến": p.callsign, "Hãng": p.callsign.str[:3].map(AIRLINES), "Dự kiến": local(p.eta, airport).dt.strftime("%H:%M"),
        "Còn (phút)": minutes.clip(lower=0).round(), "Cách (km)": p.distance_km.round(), "Đường băng": p.runway_id,
        "Slot": local(p.slot, airport).dt.strftime("%H:%M"), "Cửa": p.gate_code}).fillna("–"), hide_index=True,
        column_config={"Tình trạng": st.column_config.Column(width=175)})
    st.caption("Giờ dự kiến tính theo đường thẳng với tốc độ hiện tại. Đường băng, slot và cửa là giả lập.")


def density_chart(airport):
    st.subheader("Mật độ quanh sân bay")
    d = pg("""SELECT window_end, aircraft_50km AS "Trong 50 km", aircraft_100km AS "Trong 100 km" FROM serving.tma_density
        WHERE airport = %s AND window_end BETWEEN now() - interval '1 hour' AND now() ORDER BY 1""", airport)
    if d.empty:
        return st.info("Chưa đủ dữ liệu cho cửa sổ 10 phút.")
    d["window_end"] = local(d.window_end, airport)
    d = d.set_index("window_end").asfreq("1min").reset_index()  # empty minutes stay empty instead of a straight line
    st.altair_chart(alt.Chart(d.melt("window_end", var_name="Vùng", value_name="Số máy bay")).mark_line(strokeWidth=2).encode(
        x=alt.X("window_end:T", title="Giờ địa phương", axis=alt.Axis(format="%H:%M")), y="Số máy bay:Q",
        color=alt.Color("Vùng:N", scale=alt.Scale(domain=["Trong 100 km", "Trong 50 km"], range=["#3987e5", "#d95926"]), legend=alt.Legend(orient="top", title=None)),
        tooltip=["Vùng", alt.Tooltip("window_end:T", title="Lúc", format="%H:%M"), "Số máy bay"]), width="stretch", height=300)
    st.caption("Số máy bay khác nhau trong 10 phút gần nhất, tính lại mỗi phút.")


def timeline(airport):
    st.subheader("Dòng thời gian cảnh báo, 2 giờ gần đây")
    t = pg("""SELECT alert_type, severity, coalesce(runway_id, airport) AS place, greatest(first_seen, now() - interval '2 hours') AS first_seen,
        greatest(last_seen, first_seen + interval '10 seconds') AS ended, count(*) AS n  -- last_seen: resolved_at also counts shutdown time
        FROM serving.alerts WHERE airport = %s AND last_seen > now() - interval '2 hours' GROUP BY 1, 2, 3, 4, 5""", airport)
    if t.empty:
        return st.info("Không có cảnh báo nào trong 2 giờ gần đây.")
    t["Sự cố"] = [KINDS[k][0].format(place=p).replace(" đang", "") for k, p in zip(t.alert_type, t.place)]
    t["Bắt đầu"], t["Kết thúc"] = local(t.first_seen, airport), local(t.ended, airport)
    now = pd.Timestamp.now(TIMEZONES.get(airport, "UTC")).tz_localize(None)
    span = alt.Scale(domain=[(now - pd.Timedelta(hours=2)).isoformat(), now.isoformat()])
    t["Mức"] = t.severity.map(lambda s: SEVERITY[s][2])
    st.altair_chart(alt.Chart(t[["Sự cố", "Bắt đầu", "Kết thúc", "Mức", "n"]]).mark_bar(height=14, cornerRadius=3).encode(
        x=alt.X("Bắt đầu:T", title="Giờ địa phương", scale=span, axis=alt.Axis(format="%H:%M")), x2="Kết thúc:T",
        y=alt.Y("Sự cố:N", title=None, axis=alt.Axis(labelLimit=320)),
        color=alt.Color("Mức:N", scale=alt.Scale(domain=[s[2] for s in SEVERITY.values()], range=["#dc3c3d", "#f18a59", "#3987e5"]),
                        legend=alt.Legend(orient="top", title=None)),
        tooltip=["Sự cố", "Mức", alt.Tooltip("Bắt đầu:T", format="%H:%M:%S"), alt.Tooltip("Kết thúc:T", format="%H:%M:%S"),
                 alt.Tooltip("n:Q", title="Số cảnh báo")]), width="stretch")


@st.fragment(run_every=5)
def live():
    alerts = incidents(open_alerts())
    urgent = {i["key"] for i in alerts if i["severity"] == "HIGH"}
    new = urgent - st.session_state.get("known_urgent", urgent)
    st.session_state.known_urgent = urgent
    if new:
        st.session_state.popup = new
        st.rerun()

    first = next(iter(AIRPORTS))
    with st.container(horizontal=True, vertical_alignment="center"):
        airport = st.segmented_control("Sân bay", list(AIRPORTS), default=first, label_visibility="collapsed", key="airport",
                                       format_func=lambda c: f"{c} · {AIRPORTS[c][2]}") or first
        status = st.empty()
        st.caption(f"Giờ tại sân bay: {pd.Timestamp.now(TIMEZONES.get(airport, 'UTC')):%H:%M:%S %Z}")
    pos = pg("""SELECT icao24, coalesce(callsign, icao24) AS callsign, latitude, longitude, altitude_m, velocity_ms, true_track,
        distance_km, inbound, on_ground, eta, event_ts, source FROM serving.aircraft_latest
        WHERE airport = %s AND event_ts > now() - interval '2 minutes'""", airport)
    slots = load_slots(airport)
    closed = set(pg("SELECT runway_id FROM runway_status WHERE airport_icao = %s AND status <> 'OPEN'", airport).runway_id)
    age = (pd.Timestamp.now("UTC") - pos.event_ts.max()).total_seconds() if len(pos) else None
    if age is None:
        status.badge("MẤT TÍN HIỆU", icon=":material/signal_disconnected:", color="red")
    elif "opensky-live" in set(pos.source):
        status.badge("TRỰC TIẾP", icon=":material/sensors:", color="green")
    else:
        status.badge("PHÁT LẠI", icon=":material/replay:", color="violet", help="Dữ liệu OpenSky đã thu trước đó, phát lại theo giờ hiện tại")

    here = [i for i in alerts if i["airport"] == airport]
    for col, (label, value) in zip(st.columns(4), {
            "Máy bay đang theo dõi": len(pos), "Đang tiếp cận": int(pos.inbound.sum()) if len(pos) else 0,
            "Sự cố đang mở": len(here), "Độ trễ dữ liệu": f"{age:.0f} giây" if age is not None else "không có dữ liệu"}.items()):
        col.metric(label, value, border=True)

    left, right = st.columns([5, 3])
    with left:
        if len(pos):
            radar(airport, pos, {c for i in here for c in i["involved"]}, closed)
        else:
            st.info("Chưa có vị trí trong 2 phút gần đây. Kiểm tra producer và spark-stream.")
    with right, st.container(height=640, border=False):
        st.subheader("Cảnh báo đang mở")
        if not here:
            st.success("Không có cảnh báo", icon=":material/check_circle:")
        for i in here:
            incident_card(i, slots)
    left, right = st.columns([5, 3])
    with left:
        if len(pos):
            arrivals(airport, pos, slots, here)
    with right:
        density_chart(airport)
    timeline(airport)
    with st.expander("Dữ liệu mặt đất nhận qua CDC"):
        a, b = st.columns(2)
        r = pg("SELECT runway_id, status, reason, updated_at FROM runway_status WHERE airport_icao = %s ORDER BY status = 'OPEN', 1", airport)
        when = lambda c: st.column_config.DatetimeColumn(c, format="HH:mm:ss")
        if len(r):
            a.dataframe(r.assign(updated_at=local(r.updated_at, airport)), hide_index=True, column_config={
                "runway_id": "Đường băng", "status": "Trạng thái", "reason": "Lý do", "updated_at": when("Cập nhật")})
        if len(slots):
            b.dataframe(slots[["callsign", "runway_id", "slot", "slot_status", "gate_code"]].assign(slot=local(slots.slot, airport)), hide_index=True,
                        column_config={"callsign": "Chuyến", "runway_id": "Đường băng", "slot": when("Slot"), "slot_status": "Trạng thái slot", "gate_code": "Cửa"})


def history():
    try:
        span = lake("SELECT min(flight_date) a, max(flight_date) b FROM fact_historical_flights").iloc[0]
        names = lake("SELECT DISTINCT airline_key, airline_name FROM fact_historical_flights JOIN dim_airlines USING (airline_key) ORDER BY 2")
        codes = lake("SELECT origin_iata FROM fact_historical_flights GROUP BY 1 ORDER BY count(*) DESC").origin_iata.tolist()
    except Exception as e:
        return st.info(f"Chưa có dữ liệu Gold hoặc Trino chưa chạy ({type(e).__name__}). Chạy demo.ps1 history.")
    names = dict(names.itertuples(index=False))
    f1, f2, f3, f4 = st.columns([3, 2, 1, 1])
    airlines = f1.multiselect("Hãng bay", list(names), format_func=names.get, placeholder="Tất cả các hãng")
    days = f2.date_input("Khoảng ngày", (span.a, span.b), min_value=span.a, max_value=span.b, format="DD/MM/YYYY")
    origin = f3.selectbox("Sân bay đi", codes, index=None, placeholder="Tất cả")
    dest = f4.selectbox("Sân bay đến", codes, index=None, placeholder="Tất cả")
    if len(days) != 2:
        return st.info("Chọn thêm ngày kết thúc.")
    where, args = "flight_date BETWEEN ? AND ?", list(days)
    if airlines:
        where, args = where + f" AND airline_key IN ({', '.join('?' * len(airlines))})", args + airlines
    for column, value in (("origin_iata", origin), ("dest_iata", dest)):
        if value:
            where, args = where + f" AND {column} = ?", args + [value]

    pct = lambda column: f"100 * avg(CAST({column} AS integer) * 1e0)"
    k = lake(f"""SELECT count(*) n, {pct('on_time_departure')} dep, {pct('on_time')} arr, {pct('cancelled')} c, avg(greatest(arr_delay_min, 0)) d
        FROM fact_historical_flights WHERE {where}""", *args).iloc[0]
    if not k.n:
        return st.info("Không có chuyến nào khớp bộ lọc.")
    show = lambda v, unit: "không có" if pd.isna(v) else f"{v:.1f}{unit}"
    for col, (label, value) in zip(st.columns(5), {"Số chuyến": f"{int(k.n):,}", "Cất cánh đúng giờ": show(k.dep, "%"), "Hạ cánh đúng giờ": show(k.arr, "%"),
                                                    "Tỷ lệ hủy": show(k.c, "%"), "Trễ đến trung bình": show(k.d, " phút")}.items()):
        col.metric(label, value, border=True)
    st.caption("BTS, chuyến nội địa Mỹ. Đúng giờ = trễ dưới 15 phút. Không tính chuyến hủy; phần hạ cánh cũng không tính chuyến chuyển hướng.")

    a, b = st.columns(2)
    a.subheader("Hạ cánh đúng giờ theo hãng (%)")
    a.bar_chart(lake(f"""SELECT airline_name "Hãng", {pct('on_time')} "Đúng giờ" FROM fact_historical_flights JOIN dim_airlines USING (airline_key)
        WHERE {where} GROUP BY 1""", *args), x="Hãng", y="Đúng giờ", horizontal=True, sort="-Đúng giờ")
    b.subheader("Đúng giờ theo giờ khởi hành (%)")
    b.line_chart(lake(f"""SELECT scheduled_departure_hour "Giờ địa phương", {pct('on_time_departure')} "Cất cánh", {pct('on_time')} "Hạ cánh"
        FROM fact_historical_flights WHERE {where} GROUP BY 1 HAVING count(*) >= 100 ORDER BY 1""", *args), x="Giờ địa phương")
    a.subheader("Nguyên nhân trễ (giờ)")
    a.bar_chart(lake(f"""SELECT cause "Nguyên nhân", sum(m) / 60 "Giờ" FROM fact_historical_flights CROSS JOIN UNNEST(
        ARRAY['Hãng bay', 'Thời tiết', 'Không lưu (NAS)', 'An ninh', 'Máy bay đến trễ'],
        ARRAY[carrier_delay_min, weather_delay_min, nas_delay_min, security_delay_min, late_aircraft_delay_min]) AS t(cause, m)
        WHERE {where} GROUP BY 1""", *args), x="Nguyên nhân", y="Giờ", horizontal=True, sort="-Giờ")
    b.subheader("Trễ dây chuyền theo giờ (phút mỗi chuyến)")
    b.line_chart(lake(f"""SELECT scheduled_departure_hour "Giờ địa phương", avg(propagated_delay_min) "Trễ từ chặng trước"
        FROM fact_historical_flights WHERE NOT cancelled AND {where} GROUP BY 1 HAVING count(*) >= 100 ORDER BY 1""", *args),
                 x="Giờ địa phương", y="Trễ từ chặng trước")
    st.subheader("Đội tàu bay theo hãng")
    st.dataframe(lake(f"""WITH fleet AS (SELECT airline_key, aircraft_key, count(*) AS flights
            FROM fact_historical_flights JOIN dim_aircraft ON aircraft_key = tail_number WHERE {where} GROUP BY 1, 2),
        kinds AS (SELECT airline_key, model, row_number() OVER (PARTITION BY airline_key ORDER BY count(*) DESC, model) AS rn
            FROM fleet JOIN dim_aircraft USING (aircraft_key) WHERE model IS NOT NULL GROUP BY 1, 2)
        SELECT airline_name "Hãng", count(*) "Số tàu bay", avg(year(current_date) - year_built) "Tuổi trung bình (năm)", max(top) "Loại nhiều nhất",
            1e0 * sum(flights) / count(*) "Chuyến mỗi tàu bay"
        FROM fleet JOIN dim_aircraft USING (aircraft_key) JOIN dim_airlines USING (airline_key)
            LEFT JOIN (SELECT airline_key, model AS top FROM kinds WHERE rn = 1) USING (airline_key)
        GROUP BY 1 ORDER BY 2 DESC""", *args), hide_index=True, column_config={
            c: st.column_config.NumberColumn(format="%.1f") for c in ("Tuổi trung bình (năm)", "Chuyến mỗi tàu bay")})
    st.caption("Loại máy bay và năm sản xuất: danh mục đăng ký của FAA, ghép theo số đăng ký. Tàu bay không còn trong danh mục thì không có loại và tuổi.")


def quality():
    d = pg("""SELECT gate, check_name, passed, blocking, details, run_at FROM serving.dq_results d
        WHERE run_at = (SELECT max(run_at) FROM serving.dq_results WHERE gate = d.gate) ORDER BY passed, gate, check_name""")
    if d.empty:
        return st.info("Chưa có lần kiểm tra nào. Chạy DAG build_gold trước.")
    blocked = d[~d.passed & d.blocking]
    if len(blocked):
        st.error(f"{len(blocked)} kiểm tra bắt buộc không đạt. Dữ liệu mới không được đưa sang Gold.", icon=":material/block:")
    elif not d.passed.all():
        st.warning(f"Dữ liệu được đưa sang Gold. Có {int((~d.passed).sum())} mục bất thường cần xem lại.", icon=":material/warning:")
    else:
        st.success("Tất cả kiểm tra đều đạt. Dữ liệu được đưa sang Gold.", icon=":material/check_circle:")
    names = {"silver": "Cổng 1: Silver, trước khi dựng Gold", "gold_audit": "Cổng 2: Gold, trước khi xuất bản"}
    for col, (gate, g) in zip(st.columns(2), d.groupby("gate", sort=False)):
        col.metric(names.get(gate, gate), f"{int(g.passed.sum())}/{len(g)} đạt", border=True)
        col.caption(f"Chạy lúc {g.run_at.max():%d/%m/%Y %H:%M} UTC")
    st.dataframe(pd.DataFrame({"Kết quả": ["✅ Đạt" if p else "⛔ Lỗi" if b else "⚠️ Bất thường" for p, b in zip(d.passed, d.blocking)],
                               "Cổng": d.gate, "Kiểm tra": d.check_name, "Bắt buộc": d.blocking, "Chi tiết": d.details}), hide_index=True)


if popup := st.session_state.pop("popup", None):
    alert_dialog(popup)
# on_change="rerun" tells which tab is open, so Trino is only queried when its tab is
tab_live, tab_history, tab_dq = st.tabs(["Radar trực tiếp", "Hiệu suất lịch sử", "Chất lượng dữ liệu"], key="tab", on_change="rerun")
if tab_live.open:
    with tab_live:
        live()
if tab_history.open:
    with tab_history:
        history()
if tab_dq.open:
    with tab_dq:
        quality()
