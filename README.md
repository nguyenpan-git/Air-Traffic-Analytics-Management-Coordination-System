# Hệ thống phân tích, quản lý và điều phối giao thông hàng không

Hệ thống giám sát máy bay quanh San Diego (KSAN) và Los Angeles (KLAX), **mô phỏng** cảnh báo điều phối và phân tích lịch sử đúng giờ. Không dùng cho điều hành bay thật.

![Radar](docs/radar.png)

Khi đường băng đóng, hộp thoại cảnh báo tự bật lên và gộp mọi chuyến bị ảnh hưởng thành một sự cố:

![Hộp thoại cảnh báo](docs/alert.png)

## Kiến trúc

```mermaid
flowchart LR
  OS[OpenSky ADS-B] --> P[Producer live/replay] --> K[(Kafka, 3 broker)]
  PG[(PostgreSQL ops)] --> D[Debezium] --> K
  K --> S[Spark Structured Streaming]
  S --> B[(Iceberg bronze, silver)]
  S --> V[(PostgreSQL serving)] --> ST[Streamlit radar]
  S -. bản ghi lỗi .-> Q[adsb-dlq]
  BTS[BTS, OurAirports, OpenFlights, FAA] -- COPY --> PH[(PostgreSQL<br/>history, reference)] -- Spark JDBC --> SB[Spark batch] --> B
  B --> G1{Cổng chất lượng} --> DBT[dbt gold_audit] --> G2{Cổng chất lượng} --> G[(gold)]
  G --> T[Trino] --> SU[Superset]
  T --> ST
  A[Airflow] -.-> SB & G1 & DBT & G2
```

Giải thích đầy đủ các thành phần, luồng dữ liệu, số đo và giới hạn: [báo cáo kiến trúc](docs/architecture.md).

| Nguồn | Dữ liệu | Thật hay giả lập |
|---|---|---|
| ADS-B | OpenSky, gọi trực tiếp (`MODE=live`) hoặc phát lại bản đã lưu với giờ hiện tại (`MODE=replay`) | Thật. Riêng `source=synthetic` là máy bay thử `TEST001` và bản ghi lỗi |
| Lịch sử | BTS On-Time Performance 07–09/2026 | Thật |
| Danh mục | OurAirports, OpenFlights; tàu bay và ranh giới vùng trời từ FAA | Thật |
| Vận hành mặt đất | 4 bảng PostgreSQL | Giả lập, trên đường băng và callsign thật |

## Chạy lần đầu

Cần Windows và [Docker Desktop](https://www.docker.com/products/docker-desktop/) đang mở, với ít nhất 8 GB RAM và 4 CPU cho Docker. Không cần tài khoản nào. Mở PowerShell:

```powershell
git clone https://github.com/nguyenpan-git/Air-Traffic-Analytics-Management-Coordination-System.git
cd Air-Traffic-Analytics-Management-Coordination-System

# Phần 1: radar trực tiếp, mở http://localhost:8501
powershell -ExecutionPolicy Bypass -File setup.ps1 live

# Phần 2: dữ liệu lịch sử, Airflow, Superset (tự tắt phần 1 để đủ RAM)
powershell -ExecutionPolicy Bypass -File setup.ps1 history
```

`setup.ps1` tự tạo `.env` với mật khẩu ngẫu nhiên, build image, nạp dữ liệu và bật dịch vụ. Lần đầu phải tải nhiều GB image. Nếu dừng giữa chừng thì chạy lại lệnh đó. Những lần sau dùng `demo.ps1` ở mục Demo.

Máy Mac/Linux chưa được thử.

## Dữ liệu lấy từ đâu

| Thư mục | Nội dung | Có trong repo? | Cách có dữ liệu |
|---|---|---|---|
| `data/reference/` | Sân bay, đường băng, hãng bay, tàu bay, vùng TMA/FIR | Có | Có sẵn khi clone |
| `data/adsb/` | Vị trí máy bay | Không | `MODE=live` gọi OpenSky và tự lưu bản sao vào đây |
| `data/bts/` | Lịch sử chuyến bay, khoảng 93 MB | Không | Airflow tự tải từ trang BTS |
| PostgreSQL | Lịch bay, slot, cửa, đường băng | Không | Sinh bằng lệnh `sim seed` ở mục Demo |

BTS và danh mục được chép từ file vào PostgreSQL (schema `history`, `reference`), rồi Spark đọc qua JDBC để ghi vào lakehouse. BTS được đọc bằng 4 kết nối song song.

OpenSky không cần tài khoản cho khoảng 30 phút dữ liệu trực tiếp mỗi ngày. Hết hạn mức thì đổi `MODE=replay` trong `.env` để phát lại phần đã lưu, rồi chạy `docker compose --profile streaming up -d producer`.

## Các giao diện

| Giao diện | Địa chỉ |
|---|---|
| Radar, cảnh báo, OTP (Streamlit) | http://localhost:8501 |
| Superset (`admin`, mật khẩu trong `.env`) | http://localhost:8088/superset/dashboard/otp/ |
| Airflow | http://localhost:8080 |
| Trino | http://localhost:8085 |
| Spark UI | http://localhost:4040 |
| Kafka UI (`--profile ui`) | http://localhost:8090 |
| Marquez (`--profile lineage`) | http://localhost:3001 |

![Dashboard Superset](docs/superset.png)

Các cổng chỉ mở cho máy này. Airflow và Trino không có đăng nhập, đừng mở ra mạng ngoài.

## Demo

Máy ít RAM thì chạy từng phần, dữ liệu vẫn giữ khi chuyển:

```powershell
powershell -ExecutionPolicy Bypass -File demo.ps1 live      # radar và cảnh báo
powershell -ExecutionPolicy Bypass -File demo.ps1 history   # Airflow, Trino, Superset
powershell -ExecutionPolicy Bypass -File demo.ps1 stop
```

Chạy `seed` khi radar đã có máy bay. Slot bắt đầu sau 5 phút, nên chạy lại `seed` trước mỗi lần demo. Chỉ máy bay đang hướng về sân bay mới được cấp slot, nên lúc vắng (ban đêm ở California) sẽ có ít slot.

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

Máy bay được coi là "đang tiếp cận" khi ở trong 100 km, bay về phía sân bay, không lấy độ cao, bay nhanh hơn 60 m/s, và không quá thấp so với quãng đường còn lại. Điều kiện tốc độ loại máy bay nhỏ đáp ở các sân bay địa phương. Điều kiện độ cao dựa trên dốc hạ cánh chuẩn 3° (khoảng 52 m độ cao cho mỗi km): máy bay thấp hơn nhiều so với dốc này thường đáp ở một sân bay gần hơn. Dấu hiệu này vẫn có thể nhầm, vì OpenSky không cho biết điểm đến.

ETA tính theo đường thẳng với tốc độ hiện tại, nên chỉ mang tính minh họa. Ngưỡng năng lực là giá trị demo.

## Kiểm thử và bằng chứng

```powershell
docker compose run --rm spark /app/streaming/tests/test_rules.py   # quy tắc và phân loại bản ghi lỗi
docker compose kill spark-stream; docker compose --profile streaming up -d spark-stream
docker compose run --rm spark /app/lakehouse/verify.py bronze       # không mất, không trùng offset
docker compose run --rm spark /app/lakehouse/verify.py silver       # khớp với PostgreSQL, kể cả DELETE
docker compose run --rm spark /app/lakehouse/verify.py timetravel
docker compose run --rm spark /app/lakehouse/verify.py audit        # dựng lại vùng trời và đường băng lúc xảy ra cảnh báo gần nhất
docker compose run --rm spark /app/lakehouse/verify.py schema       # thêm, đổi tên, đổi kiểu cột mà không ghi lại file dữ liệu
docker compose run --rm spark /app/lakehouse/jdbc_benchmark.py      # đọc PostgreSQL song song, ghi docs/jdbc_results.md
docker compose run --rm spark /app/lakehouse/tuning.py              # ghi docs/tuning_results.md
docker compose --profile benchmark run --rm hadoop-benchmark        # Sqoop và MapReduce, ghi docs/hadoop_results.md
```

`tuning.py` và `hadoop-benchmark` nên chạy khi đã dừng `spark-stream` và `producer` để số đo ổn định. `hadoop-benchmark` cần PostgreSQL đang chạy, dữ liệu trong `data/bts`, và 7 GB RAM; lần đầu tải thêm khoảng 1 GB. Kết quả: [docs/tuning_results.md](docs/tuning_results.md), [docs/jdbc_results.md](docs/jdbc_results.md), [docs/hadoop_results.md](docs/hadoop_results.md).

**Tài liệu bảng dữ liệu (dbt docs):** tải [docs/dbt_docs.html](docs/dbt_docs.html) về rồi mở bằng trình duyệt, vì GitHub không hiển thị file HTML. Tạo lại sau khi sửa model:

```powershell
docker compose exec airflow bash -c "cd /app/analytics/dbt && DBT_TARGET_PATH=/tmp/dbt-target DBT_PROFILES_DIR=. /opt/tools/venv/bin/dbt docs generate --static"
docker compose cp airflow:/tmp/dbt-target/static_index.html docs/dbt_docs.html
```

**Nguồn gốc dữ liệu (lineage):** Marquez vẽ đường đi từ bảng silver đến bảng gold, thu tự động khi Airflow chạy.

![Lineage của fact_historical_flights](docs/lineage.png)

Mức cột: mỗi cột của bảng chuyến bay được tính từ những cột nào.

![Lineage mức cột của fact_historical_flights](docs/lineage_columns.png)

```powershell
$env:OPENLINEAGE_URL = "http://marquez:5000"
docker compose --profile lineage --profile auxiliary up -d marquez marquez-web airflow   # rồi chạy DAG build_gold
```

## Vận hành

- **Cập nhật từ bản cũ:** sau `git pull`, chạy lại `setup.ps1 live` rồi `setup.ps1 history` để build image và nạp danh mục mới. Dữ liệu đã có vẫn giữ.
- **Nạp lại một tháng:** `docker compose run --rm spark /app/lakehouse/batch.py bts 2026-08`. Chỉ thay dữ liệu của tháng đó. Nếu số dòng trong PostgreSQL và bronze khác nhau, lệnh báo lỗi và không đụng tới silver.
- **Cổng chất lượng báo lỗi:** `build_gold` dừng, bảng `gold` giữ bản cũ. Xem tab "Chất lượng dữ liệu" hoặc bảng `serving.dq_results`.
- **Replication slot phình to:** thường do Debezium dừng. Kiểm tra bằng
  `SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;`
  Slot bị giới hạn 2 GB, vượt quá thì PostgreSQL hủy slot và phải snapshot lại.
- **`lake_maintenance` báo lỗi một bảng:** các bảng còn lại vẫn được dọn, log ghi tên bảng hỏng. Đừng đổi tên một bảng Iceberg rồi tạo bảng mới trùng tên cũ: hai bảng dùng chung thư mục, và bước dọn file của bảng này sẽ xóa file của bảng kia.
- **Tạo lại container Kafka:** sau đó chạy `docker compose restart connect spark-stream`. Broker có thể đổi IP, và Debezium vẫn báo RUNNING dù không gửi được sự kiện.
- **`SQLITE_BUSY` hoặc "500: Unknown failure" khi ghi bảng:** catalog Iceberg dùng SQLite nên phải giữ `CATALOG_CLIENTS: "1"`. Với 2 kết nối, một kết nối đọc bị treo sẽ chặn mọi lệnh ghi.
- **Tắt máy:** dùng `demo.ps1 stop`. Lệnh này dừng producer, chờ Spark đọc hết Kafka rồi mới tắt phần còn lại.
- **`spark-stream` khởi động lại liên tục, log có "Some data may have been lost":** Kafka chỉ giữ ADS-B 2 ngày. Nếu hệ thống tắt khi còn bản ghi chưa đọc, chúng sẽ hết hạn và Spark dừng để báo mất dữ liệu. Để chấp nhận đoạn đã mất và chạy tiếp:
  1. `docker compose --profile "*" stop spark-stream`
  2. `docker compose run --rm -e FAIL_ON_DATA_LOSS=false spark-stream`, chờ vài dòng `ops batch` và khoảng 1 phút, rồi nhấn Ctrl+C.
  3. `docker compose --profile streaming up -d spark-stream`
  4. Chạy `verify.py bronze`, chép các dòng `GAP` vào `data/known_gaps.txt` theo dạng `adsb-events 0 527 531` (topic, partition, offset đầu, offset cuối). Đoạn thiếu khác vẫn bị báo lỗi.
- **Cập nhật danh mục tàu bay và vùng trời của FAA:** `docker compose run --rm --entrypoint python -v ./data/reference:/app/data/reference sim /app/ingestion/fetch_faa.py`, rồi chạy lại `batch.py reference`.
- **Đổi sân bay:** sửa `ARRIVAL_RUNWAYS` trong `.env` (và mã sân bay trong `ingestion/fetch_faa.py` nếu muốn vẽ vùng TMA/FIR), chạy lại `batch.py reference`, rồi `docker compose --profile streaming --profile auxiliary up -d producer spark-stream dashboard`.
- **Dùng OpenSky trực tiếp:** đặt `MODE=live` trong `.env`. Với 2 sân bay ở nhịp 10 giây, hạn mức ẩn danh đủ khoảng 30 phút mỗi ngày, tài khoản miễn phí khoảng 5,5 giờ. Có tài khoản thì điền `OPENSKY_CLIENT_ID` và `OPENSKY_CLIENT_SECRET`.
- **Báo lỗi qua Discord:** điền `DISCORD_WEBHOOK_URL` trong `.env` rồi tạo lại container Airflow (`docker compose --profile auxiliary up -d airflow`). Để trống thì lỗi chỉ ghi vào log.
- **Tắt:** `docker compose --profile "*" down`. Thêm `-v` sẽ **xóa toàn bộ dữ liệu** trong lakehouse và PostgreSQL.

## Nguồn dữ liệu và ghi công

- Vị trí máy bay: [The OpenSky Network](https://opensky-network.org). Dữ liệu thu được không được đăng lại trong repo này.
- Sân bay, đường băng: [OurAirports](https://ourairports.com/data/), thuộc phạm vi công cộng.
- Hãng bay: [OpenFlights](https://openflights.org/data.html), giấy phép Open Database License (ODbL).
- Tàu bay và vùng trời: [FAA Aircraft Registry](https://www.faa.gov/licenses_certificates/aircraft_certification/aircraft_registry/releasable_aircraft_download/) và [FAA Aeronautical Data](https://ais-faa.opendata.arcgis.com/), thuộc phạm vi công cộng. Chỉ giữ thông tin tàu bay, không giữ tên và địa chỉ chủ sở hữu.
- Lịch sử chuyến bay: [Bureau of Transportation Statistics](https://www.transtats.bts.gov), Bộ Giao thông Hoa Kỳ.

## Thư mục theo vai trò

| Vai trò trong Project Brief | Thư mục |
|---|---|
| 1. Ingestion, Kafka, CDC | `docker-compose.yml`, `ingestion/` |
| 2. Lakehouse, Spark tuning | `lakehouse/`, `trino/` |
| 3. Streaming | `streaming/` |
| 4. Airflow, dbt, chất lượng, BI | `analytics/` |
