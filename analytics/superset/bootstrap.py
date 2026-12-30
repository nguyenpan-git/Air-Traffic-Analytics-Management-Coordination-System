"""Create the Trino connection, datasets, charts and the OTP dashboard. Safe to run again.

docker compose exec superset /app/.venv/bin/python /app/bootstrap.py
"""
import json

from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db
    from superset.connectors.sqla.models import SqlaTable, SqlMetric
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    def get(model, **key):
        obj = db.session.query(model).filter_by(**key).first()
        if not obj:
            obj = model(**key)
            db.session.add(obj)
        return obj

    lake = get(Database, database_name="Lakehouse (Trino)")
    lake.set_sqlalchemy_uri("trino://superset@trino:8080/lake")
    db.session.flush()

    def dataset(name, sql, metrics):
        t = get(SqlaTable, table_name=name)
        t.database, t.schema, t.sql = lake, "gold", sql
        db.session.flush()
        t.fetch_metadata()
        have = {m.metric_name: m for m in t.metrics}
        for k, v in metrics.items():
            if k in have:
                have[k].expression = v
            else:
                t.metrics.append(SqlMetric(metric_name=k, expression=v))
        db.session.flush()
        return t

    flights = dataset("flights", """SELECT f.flight_date, f.scheduled_departure_hour, f.on_time, f.on_time_departure, f.cancelled, f.propagated_delay_min,
        a.airline_name, f.origin_iata, f.origin_iata || '-' || f.dest_iata AS route
        FROM lake.gold.fact_historical_flights f JOIN lake.gold.dim_airlines a USING (airline_key)""",
        {"Hạ cánh đúng giờ": "100 * avg(CAST(on_time AS integer) * 1e0)", "Cất cánh đúng giờ": "100 * avg(CAST(on_time_departure AS integer) * 1e0)",
          "Số chuyến": "count(*)", "Phút trễ từ chặng trước": "avg(propagated_delay_min) FILTER (WHERE NOT cancelled)"})
    causes = dataset("delay_causes", """SELECT flight_date, cause, minutes FROM lake.gold.fact_historical_flights CROSS JOIN UNNEST(
        ARRAY['Hãng bay', 'Thời tiết', 'Không lưu (NAS)', 'An ninh', 'Máy bay đến trễ'],
        ARRAY[carrier_delay_min, weather_delay_min, nas_delay_min, security_delay_min, late_aircraft_delay_min]) AS t(cause, minutes)
        WHERE minutes > 0""", {"Giờ trễ": "sum(minutes) / 60"})

    airspace = dataset("airspace", """SELECT airport, date_trunc('minute', event_ts) AS minute_utc, date_format(date_trunc('minute', event_ts), '%Hh') AS hour_utc,
        count(DISTINCT icao24) FILTER (WHERE distance_km <= 50) AS aircraft_50km
        FROM lake.silver.adsb_states WHERE source <> 'synthetic' AND NOT on_ground AND airport IN (SELECT icao FROM lake.silver.airports WHERE monitored) GROUP BY 1, 2, 3""",
        {"Máy bay trong 50 km": "avg(aircraft_50km)"})
    alerts = dataset("alerts", """SELECT airport_key AS airport, first_seen, CASE alert_type WHEN 'RUNWAY_UNAVAILABLE' THEN 'Đường băng đóng'
        WHEN 'SLOT_CONFLICT' THEN 'Trùng slot' WHEN 'ETA_CONFLICT' THEN 'Xung đột ETA' WHEN 'CONGESTION' THEN 'Ùn tắc' ELSE 'Bay vòng chờ' END AS kind
        FROM lake.gold.fact_coordination_events WHERE airport_key IN (SELECT icao FROM lake.silver.airports WHERE monitored)""", {"Số cảnh báo": "count(*)"})

    def chart(name, viz, table, **params):
        s = get(Slice, slice_name=name)
        s.viz_type, s.datasource_type, s.datasource_id, s.datasource_name = viz, "table", table.id, table.table_name
        s.params = json.dumps({"datasource": f"{table.id}__table", "viz_type": viz, "row_limit": 1000, "adhoc_filters": [],
                               "time_range": "No filter", **params})
        s.query_context = None
        return s

    bar = dict(orientation="horizontal", x_axis_sort_asc=True)
    charts = [
        chart("OTP theo ngày (%)", "echarts_timeseries_line", flights, x_axis="flight_date", time_grain_sqla="P1D", metrics=["Hạ cánh đúng giờ"], groupby=[]),
        chart("OTP theo hãng (%)", "echarts_timeseries_bar", flights, x_axis="airline_name", metrics=["Hạ cánh đúng giờ"], groupby=[], **bar),
        chart("Nguyên nhân trễ (giờ)", "echarts_timeseries_bar", causes, x_axis="cause", metrics=["Giờ trễ"], groupby=[], **bar),
        chart("Trễ dây chuyền theo giờ (phút/chuyến)", "echarts_timeseries_line", flights, x_axis="scheduled_departure_hour",
              metrics=["Phút trễ từ chặng trước"], groupby=[]),
        chart("Đúng giờ khi cất cánh và hạ cánh, theo giờ (%)", "echarts_timeseries_line", flights, x_axis="scheduled_departure_hour",
              metrics=["Cất cánh đúng giờ", "Hạ cánh đúng giờ"], groupby=[],  # hours with a handful of flights say nothing
              adhoc_filters=[{"clause": "HAVING", "expressionType": "SQL", "sqlExpression": "count(*) >= 100"}]),
        chart("Vùng trời: số máy bay trung bình trong 50 km, theo giờ UTC trong ngày", "echarts_timeseries_bar", airspace, x_axis="hour_utc", x_axis_sort_asc=True,
              metrics=["Máy bay trong 50 km"], groupby=["airport"]),
        chart("Vùng trời: số cảnh báo mô phỏng theo loại", "echarts_timeseries_bar", alerts, x_axis="kind", metrics=["Số cảnh báo"], groupby=["airport"],
              stack="Stack", **bar),
        chart("20 chặng đông nhất", "table", flights, query_mode="aggregate", groupby=["route"], metrics=["Số chuyến", "Hạ cánh đúng giờ"],
              row_limit=20, order_desc=True, timeseries_limit_metric="Số chuyến"),
    ]
    db.session.flush()
    dash = get(Dashboard, dashboard_title="Hiệu suất khai thác (BTS)")
    dash.slug, dash.published, dash.slices = "otp", True, charts
    pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for i in range(0, len(charts), 2):
        row = f"ROW-{i}"
        pos["GRID_ID"]["children"].append(row)
        pair = charts[i:i + 2]
        pos[row] = {"type": "ROW", "id": row, "children": [f"CHART-{c.id}" for c in pair], "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for c in pair:
            pos[f"CHART-{c.id}"] = {"type": "CHART", "id": f"CHART-{c.id}", "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                                    "meta": {"chartId": c.id, "width": 12 // len(pair), "height": 50, "sliceName": c.slice_name}}
    dash.position_json = json.dumps(pos)
    db.session.commit()
    print("dashboard: http://localhost:8088/superset/dashboard/otp/")
