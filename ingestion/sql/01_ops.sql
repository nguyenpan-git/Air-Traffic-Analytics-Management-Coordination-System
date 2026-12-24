-- Ground operations (source 3). Simulated data, see ingestion/simulate.py.
CREATE TABLE runway_status (
  runway_id    text PRIMARY KEY,               -- <airport_icao>_<runway_ident>, e.g. KSAN_27
  airport_icao text NOT NULL,
  status       text NOT NULL CHECK (status IN ('OPEN', 'CLOSED', 'MAINTENANCE')),
  reason       text,
  updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE flight_schedules (
  flight_id         text PRIMARY KEY,
  callsign          text NOT NULL,
  airline_icao      text,
  origin_icao       text,
  dest_icao         text NOT NULL,
  scheduled_arrival timestamptz NOT NULL,
  estimated_arrival timestamptz NOT NULL,
  status            text NOT NULL CHECK (status IN ('SCHEDULED', 'EN_ROUTE', 'DELAYED', 'LANDED', 'CANCELLED')),
  updated_at        timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE runway_slots (
  slot_id             text PRIMARY KEY,
  flight_id           text NOT NULL REFERENCES flight_schedules,
  callsign            text NOT NULL,
  runway_id           text NOT NULL REFERENCES runway_status,
  slot_type           text NOT NULL CHECK (slot_type IN ('ARRIVAL', 'DEPARTURE')),
  allocated_slot_time timestamptz NOT NULL,
  slot_status         text NOT NULL CHECK (slot_status IN ('CONFIRMED', 'CONFLICT', 'REASSIGNED')),
  updated_at          timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE gate_assignments (
  assignment_id text PRIMARY KEY,
  flight_id     text NOT NULL REFERENCES flight_schedules,
  callsign      text NOT NULL,
  airport_icao  text NOT NULL,
  gate_code     text NOT NULL,
  status        text NOT NULL CHECK (status IN ('ASSIGNED', 'OCCUPIED', 'CHANGED')),
  updated_at    timestamptz NOT NULL DEFAULT now()
);
-- FULL: UPDATE and DELETE events carry every column in "before"
ALTER TABLE runway_status    REPLICA IDENTITY FULL;
ALTER TABLE flight_schedules REPLICA IDENTITY FULL;
ALTER TABLE runway_slots     REPLICA IDENTITY FULL;
ALTER TABLE gate_assignments REPLICA IDENTITY FULL;
-- Only the source tables: the serving schema must never come back through CDC
CREATE PUBLICATION ops_pub FOR TABLE runway_status, flight_schedules, runway_slots, gate_assignments;

-- Read by Streamlit, written by Spark Structured Streaming and the quality gate
CREATE SCHEMA serving;
CREATE TABLE serving.aircraft_latest (
  icao24 text, airport text, callsign text, latitude float8, longitude float8, altitude_m float8, velocity_ms float8,
  true_track float8, vertical_rate float8, on_ground boolean, distance_km float8, inbound boolean,
  eta timestamptz, event_ts timestamptz, source text, PRIMARY KEY (icao24, airport)
);
CREATE TABLE serving.tma_density (
  airport text, window_start timestamptz, window_end timestamptz, aircraft_50km int, aircraft_100km int,
  PRIMARY KEY (airport, window_start)
);
CREATE TABLE serving.alerts (
  alert_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  alert_key text NOT NULL, alert_type text NOT NULL, severity text NOT NULL, airport text NOT NULL,
  runway_id text, callsign text, source text NOT NULL, message text NOT NULL,
  first_seen timestamptz NOT NULL DEFAULT now(), last_seen timestamptz NOT NULL DEFAULT now(), resolved_at timestamptz
);
CREATE UNIQUE INDEX one_active_alert ON serving.alerts (alert_key) WHERE resolved_at IS NULL;
CREATE TABLE serving.dq_results (
  run_at timestamptz NOT NULL DEFAULT now(), gate text, check_name text, passed boolean, blocking boolean, details text
);
