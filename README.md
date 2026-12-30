# Hệ thống phân tích, quản lý và điều phối giao thông hàng không

Bản thử nghiệm theo tab MAIN của Project Brief. Hệ thống giám sát máy bay quanh San Diego (KSAN) và Los Angeles (KLAX), **mô phỏng** cảnh báo điều phối và phân tích lịch sử đúng giờ. Không dùng cho điều hành bay thật.

![Radar](docs/radar.png)

## Kiến trúc

```mermaid
flowchart LR
  OS[OpenSky ADS-B] --> P[Producer live/replay] --> K[(Kafka, 3 broker)]
  PG[(PostgreSQL ops)] --> D[Debezium] --> K
  K --> S[Spark Structured Streaming]
  S --> B[(Iceberg bronze, silver)]
  S --> V[(PostgreSQL serving)] --> ST[Streamlit radar]
  S -. bản ghi lỗi .-> Q[adsb-dlq]
  BTS[BTS, OurAirports, OpenFlights] --> SB[Spark batch] --> B
  B --> G1{Cổng chất lượng} --> DBT[dbt gold_audit] --> G2{Cổng chất lượng} --> G[(gold)]
  G --> T[Trino] --> SU[Superset]
  T --> ST
  A[Airflow] -.-> SB & G1 & DBT & G2
```

| Nguồn | Dữ liệu | Thật hay giả lập |
|---|---|---|
| ADS-B | OpenSky, gọi trực tiếp (`MODE=live`) hoặc phát lại bản đã lưu với giờ hiện tại (`MODE=replay`) | Thật. Riêng `source=synthetic` là máy bay thử `TEST001` và bản ghi lỗi |
| Lịch sử | BTS On-Time Performance 07–09/2026 | Thật |
| Danh mục | OurAirports, OpenFlights | Thật |
| Vận hành mặt đất | 4 bảng PostgreSQL | Giả lập, trên đường băng và callsign thật |

## Chạy lần đầu

Chạy tất cả cùng lúc cần Docker Desktop với khoảng 11 GB RAM. Máy ít RAM hơn thì xem mục Demo để chạy từng phần (khoảng 5–6 GB mỗi phần). Chạy trong PowerShell tại thư mục này.

```powershell
# 1. Cấu hình: đổi mọi mật khẩu change-me trong .env
copy .env.example .env

# 2. Dữ liệu (thư mục data/ không nằm trong git)
mkdir data\adsb, data\bts, data\reference
curl.exe -L -o data/reference/airports.csv https://davidmegginson.github.io/ourairports-data/airports.csv
curl.exe -L -o data/reference/runways.csv https://davidmegginson.github.io/ourairports-data/runways.csv
curl.exe -L -o data/reference/airlines.dat https://raw.githubusercontent.com/jpatokal/openflights/master/data/airlines.dat

# 3. Build image và chạy phần lõi
docker compose --profile streaming --profile auxiliary build
docker compose --profile core up -d

# 4. Thu ADS-B thật, khoảng 25 phút (300 trong 400 lượt gọi ẩn danh mỗi ngày)
docker compose run --rm --no-deps -e MODE=capture -e MAX_ROUNDS=150 producer

# 5. Danh mục phải có trước khi bật streaming
docker compose run --rm spark /app/lakehouse/batch.py reference
docker compose --profile streaming up -d
docker compose --profile lakehouse --profile auxiliary up -d

# 6. Lịch sử: nạp 3 tháng BTS, DAG build_gold tự chạy theo sau
docker compose exec airflow airflow dags unpause ingest_bts
docker compose exec airflow airflow dags unpause build_gold
docker compose exec airflow airflow dags unpause lake_maintenance
docker compose exec airflow airflow backfill create --dag-id ingest_bts --from-date 2026-07-01 --to-date 2026-09-01

# 7. Dashboard Superset (sau khi build_gold chạy xong)
docker compose exec superset /app/.venv/bin/python /app/bootstrap.py
```

Những lần sau chỉ cần `docker compose --profile core --profile streaming --profile lakehouse --profile auxiliary up -d`.

| Giao diện | Địa chỉ |
|---|---|
| Radar, cảnh báo, OTP (Streamlit) | http://localhost:8501 |
| Superset (`admin`, mật khẩu trong `.env`) | http://localhost:8088/superset/dashboard/otp/ |
| Airflow | http://localhost:8080 |
| Trino | http://localhost:8085 |
| Spark UI | http://localhost:4040 |
| Kafka UI (`--profile ui`) | http://localhost:8090 |
| Marquez (`--profile lineage`) | http://localhost:3001 |

Các cổng chỉ mở cho máy này. Airflow và Trino không có đăng nhập, đừng mở ra mạng ngoài.

## Demo

Máy ít RAM thì chạy từng phần, dữ liệu vẫn giữ khi chuyển:

```powershell
powershell -ExecutionPolicy Bypass -File demo.ps1 live      # radar và cảnh báo
powershell -ExecutionPolicy Bypass -File demo.ps1 history   # Airflow, Trino, Superset
powershell -ExecutionPolicy Bypass -File demo.ps1 stop
```

Chạy `seed` khi radar đã có máy bay. Slot bắt đầu sau 5 phút, nên chạy lại `seed` trước mỗi lần demo.

```powershell
docker compose run --rm sim seed
docker compose run --rm sim close KSAN_27    # đóng đường băng: các chuyến có slot bị cảnh báo
docker compose run --rm sim delay KSAN_27    # dồn hai slot còn 60 giây
docker compose run --rm sim close KLAX_24R   # đóng một đường băng của Los Angeles
docker compose run --rm sim open KSAN_27     # mở lại: cảnh báo tự đóng
docker compose run --rm sim delete            # xóa chuyến: kiểm tra DELETE và tombstone
docker compose run --rm sim run 5             # biến động ngẫu nhiên trong 5 phút
```

## Quy tắc cảnh báo ([streaming/rules.py](streaming/rules.py))

| Loại | Điều kiện |
|---|---|
| `RUNWAY_UNAVAILABLE` | Đường băng không OPEN mà còn slot đến trong 60 phút |
| `SLOT_CONFLICT` | Hai slot trên cùng đường băng cách nhau dưới 120 giây |
| `ETA_CONFLICT` | Hai máy bay đang tiếp cận cùng đường băng có ETA cách nhau dưới 120 giây |
| `CONGESTION` | Số máy bay đến trong 15 phút vượt năng lực (8 chuyến cho mỗi đường băng đang mở) |
| `HOLDING_PATTERN` | Quay ít nhất một vòng cùng chiều, giữ độ cao, trong vùng nhỏ, cửa sổ 10 phút |

ETA tính theo đường thẳng với tốc độ hiện tại, nên chỉ mang tính minh họa. Ngưỡng năng lực là giá trị demo.

## Kiểm thử và bằng chứng

```powershell
docker compose run --rm spark /app/streaming/tests/test_rules.py   # quy tắc và phân loại bản ghi lỗi
docker compose kill spark-stream; docker compose --profile streaming up -d spark-stream
docker compose run --rm spark /app/lakehouse/verify.py bronze       # không mất, không trùng offset
docker compose run --rm spark /app/lakehouse/verify.py silver       # khớp với PostgreSQL, kể cả DELETE
docker compose run --rm spark /app/lakehouse/verify.py timetravel
docker compose run --rm spark /app/lakehouse/tuning.py              # ghi docs/tuning_results.md
```

`tuning.py` nên chạy khi đã dừng `spark-stream` và `producer` để số đo ổn định. Kết quả: [docs/tuning_results.md](docs/tuning_results.md).

## Vận hành

- **Nạp lại một tháng:** `docker compose run --rm spark /app/lakehouse/batch.py bts 2026-08`. Chỉ thay dữ liệu của tháng đó.
- **Cổng chất lượng báo lỗi:** `build_gold` dừng, bảng `gold` giữ bản cũ. Xem tab "Chất lượng dữ liệu" hoặc bảng `serving.dq_results`.
- **Replication slot phình to:** thường do Debezium dừng. Kiểm tra bằng
  `SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;`
  Slot bị giới hạn 2 GB, vượt quá thì PostgreSQL hủy slot và phải snapshot lại.
- **Tạo lại container Kafka:** sau đó chạy `docker compose restart connect spark-stream`. Broker có thể đổi IP, và Debezium vẫn báo RUNNING dù không gửi được sự kiện.
- **`SQLITE_BUSY` hoặc "500: Unknown failure" khi ghi bảng:** catalog Iceberg dùng SQLite nên phải giữ `CATALOG_CLIENTS: "1"`. Với 2 kết nối, một kết nối đọc bị treo sẽ chặn mọi lệnh ghi.
- **Tắt máy:** dùng `demo.ps1 stop`. Lệnh này dừng producer, chờ Spark đọc hết Kafka rồi mới tắt phần còn lại.
- **`spark-stream` khởi động lại liên tục, log có "Some data may have been lost":** Kafka chỉ giữ ADS-B 2 ngày. Nếu hệ thống tắt khi còn bản ghi chưa đọc, chúng sẽ hết hạn và Spark dừng để báo mất dữ liệu. Để chấp nhận đoạn đã mất và chạy tiếp:
  1. `docker compose --profile "*" stop spark-stream`
  2. `docker compose run --rm -e FAIL_ON_DATA_LOSS=false spark-stream`, chờ vài dòng `ops batch` và khoảng 1 phút, rồi nhấn Ctrl+C.
  3. `docker compose --profile streaming up -d spark-stream`
  4. Chạy `verify.py bronze`, chép các dòng `GAP` vào `data/known_gaps.txt` theo dạng `adsb-events 0 527 531` (topic, partition, offset đầu, offset cuối). Đoạn thiếu khác vẫn bị báo lỗi.
- **Đổi sân bay:** sửa `ARRIVAL_RUNWAYS` trong `.env`, chạy lại `batch.py reference`, rồi `docker compose --profile streaming --profile auxiliary up -d producer spark-stream dashboard`.
- **Dùng OpenSky trực tiếp:** đặt `MODE=live` trong `.env`. Với 2 sân bay ở nhịp 10 giây, hạn mức ẩn danh đủ khoảng 30 phút mỗi ngày, tài khoản miễn phí khoảng 5,5 giờ. Có tài khoản thì điền `OPENSKY_CLIENT_ID` và `OPENSKY_CLIENT_SECRET`.
- **Báo lỗi qua Discord:** điền `DISCORD_WEBHOOK_URL` trong `.env` rồi tạo lại container Airflow (`docker compose --profile auxiliary up -d airflow`). Để trống thì lỗi chỉ ghi vào log.
- **Tắt:** `docker compose --profile "*" down`. Thêm `-v` sẽ **xóa toàn bộ dữ liệu** trong lakehouse và PostgreSQL.

## Thư mục theo vai trò

| Vai trò trong Project Brief | Thư mục |
|---|---|
| 1. Ingestion, Kafka, CDC | `docker-compose.yml`, `ingestion/` |
| 2. Lakehouse, Spark tuning | `lakehouse/`, `trino/` |
| 3. Streaming | `streaming/` |
| 4. Airflow, dbt, chất lượng, BI | `analytics/` |
