# Báo cáo kiến trúc hệ thống

Hệ thống phân tích, quản lý và điều phối giao thông hàng không. Đồ án học tập, không dùng cho điều hành bay thật.

## 1. Bài toán và phạm vi

Hệ thống trả lời hai nhóm câu hỏi trên cùng một nền dữ liệu:

- **Đang xảy ra gì quanh sân bay?** Máy bay nào ở gần, chiếc nào sắp hạ cánh, đường băng đóng thì chuyến nào bị ảnh hưởng.
- **Trong quá khứ thì sao?** Hãng nào, giờ nào, chặng nào hay trễ, trễ vì đâu, và độ trễ lan sang chuyến sau ra sao.

Phạm vi là hai sân bay San Diego (KSAN) và Los Angeles (KLAX). KSAN chỉ có một đường băng, nên đóng nó là dừng toàn bộ việc hạ cánh. KLAX có bốn đường băng, nên đóng một đường chỉ làm giảm năng lực.

| Nguồn | Nội dung | Tính chất |
|---|---|---|
| OpenSky | Vị trí máy bay, 10 giây một lần | Thật |
| BTS | 1.810.625 chuyến nội địa Mỹ, tháng 7–9/2026 | Thật |
| OurAirports, OpenFlights | Sân bay, đường băng, hãng bay | Thật |
| FAA | 53.471 tàu bay động cơ tuabin; ranh giới vùng trời | Thật |
| PostgreSQL | Lịch bay, slot, cửa, trạng thái đường băng | **Giả lập**, dùng đường băng và callsign thật |

Vì nguồn cuối là giả lập, các cảnh báo về đường băng và slot là mô phỏng. BTS và ADS-B thuộc hai khoảng thời gian khác nhau nên không ghép từng chuyến với nhau.

## 2. Kiến trúc tổng thể

```mermaid
flowchart LR
  subgraph Nguồn
    OS[OpenSky]
    PG[(PostgreSQL ops)]
    FILES[BTS, OurAirports,<br/>OpenFlights, FAA]
    PH[(PostgreSQL<br/>history, reference)]
  end
  subgraph Luồng sự kiện
    P[Producer] --> K[(Kafka<br/>3 broker)]
    D[Debezium] --> K
  end
  OS --> P
  PG -- WAL --> D
  subgraph Xử lý
    S[Spark Structured<br/>Streaming]
    B[Spark batch]
  end
  K --> S
  FILES -- COPY --> PH
  PH -- JDBC --> B
  subgraph Lakehouse [Lakehouse: Iceberg trên SeaweedFS]
    BR[(Bronze)] --> SI[(Silver)] --> AU[(gold_audit)] --> GO[(Gold)]
  end
  S --> BR & SI
  B --> BR & SI
  S --> SV[(PostgreSQL serving)]
  SV --> ST[Streamlit]
  GO --> T[Trino] --> SU[Superset]
  T --> ST
  AF[Airflow] -. điều phối .-> B & AU & GO
```

Có hai đường dữ liệu:

- **Đường nóng** (vài giây): Kafka → Spark Streaming → PostgreSQL serving → radar.
- **Đường lạnh** (theo lịch): file → PostgreSQL → Spark JDBC → Bronze, Silver → dbt → Gold → Trino → Superset và tab lịch sử.

Hai đường gặp nhau ở Silver. Cảnh báo sinh ra ở đường nóng được chép về Silver để phân tích cùng dữ liệu lịch sử.

## 3. Các thành phần

| Thành phần | Phiên bản | Vai trò | Vì sao chọn |
|---|---|---|---|
| Kafka (KRaft) | 4.3.1 | Bộ đệm sự kiện | Tách nguồn khỏi nơi xử lý; đọc lại được khi Spark dừng |
| Debezium | 3.6.3 | Bắt thay đổi từ PostgreSQL | Đọc từ WAL nên thấy cả lệnh xóa và không phải truy vấn định kỳ |
| PostgreSQL | 18.6 | Nguồn vận hành, nguồn lịch sử và danh mục, bảng phục vụ radar | Radar cần đọc nhanh vài trăm dòng mới nhất, việc mà Iceberg không hợp |
| Spark | 4.1.3 | Xử lý luồng và lô | Một engine, dùng chung quy tắc cho cả hai |
| Iceberg | 1.11.0 | Định dạng bảng | `MERGE`, Time Travel, đổi cấu trúc mà không ghi lại dữ liệu |
| SeaweedFS | 4.44 | Lưu trữ kiểu S3 | Nhẹ, đủ cho một máy |
| dbt-core | 1.12 | Mô hình Star Schema | Biến đổi bằng SQL, có kiểm thử và tài liệu |
| Great Expectations | 1.24 | Cổng chất lượng | Chặn dữ liệu xấu trước khi xuất bản |
| Airflow | 3.3.2 | Điều phối | Chạy bù theo tháng, kích hoạt khi dữ liệu mới về |
| Trino | 483 | Truy vấn SQL trên Iceberg | Dùng chung cho dbt, Superset và Streamlit |
| Marquez | 0.50 | Nguồn gốc dữ liệu | Nhận lineage mức bảng và mức cột tự động từ Spark và dbt |

Tất cả chạy bằng Docker Compose trên một máy. Mỗi dịch vụ có giới hạn RAM và CPU, chia theo profile `core`, `streaming`, `lakehouse`, `auxiliary` cùng các profile phụ `lineage`, `ui`, `jobs`, `benchmark`.

## 4. Đường nóng

### 4.1. Kafka

| Topic | Partition | Cấu hình | Khóa |
|---|---|---|---|
| `adsb-events` | 6 | Replication 3, `min.insync.replicas=2`, giữ 2 ngày | `icao24` |
| `ops.public.*` (4 topic) | 1 | Replication 3 | Khóa chính của bảng |
| `adsb-dlq` | 1 | Replication 3 | `icao24` |

Producer dùng `acks=all`: một bản ghi chỉ được coi là đã gửi khi ít nhất hai broker đã lưu. Khóa `icao24` giữ các vị trí của một máy bay đúng thứ tự. Mỗi topic CDC chỉ có một partition để thứ tự thay đổi của cả bảng được giữ nguyên.

### 4.2. Spark Structured Streaming

Một ứng dụng, bốn truy vấn, mỗi truy vấn có checkpoint riêng:

| Truy vấn | Nhịp | Việc | Ghi vào |
|---|---|---|---|
| `bronze` | 20 giây | Lưu nguyên mọi bản ghi Kafka | `bronze.kafka_events` |
| `ops` | 5 giây | Làm sạch ADS-B, áp CDC, tính ETA và cảnh báo | Silver, serving, `adsb-dlq` |
| `density` | 20 giây | Đếm máy bay trong 50 và 100 km, cửa sổ 10 phút trượt 1 phút | `serving.tma_density` |
| `holding` | 30 giây | Nhận diện bay vòng chờ, cửa sổ 10 phút trượt 2 phút | `serving.alerts` |

`ops` đọc cả ADS-B lẫn CDC trong cùng một truy vấn. Nhờ vậy, khi đường băng đóng, cảnh báo được tính ngay trong lượt xử lý đó mà không phải chờ vị trí máy bay tiếp theo.

```mermaid
sequenceDiagram
  participant N as Người vận hành
  participant PG as PostgreSQL
  participant D as Debezium
  participant K as Kafka
  participant S as Spark (ops)
  participant V as serving.alerts
  participant R as Radar
  N->>PG: UPDATE runway_status = CLOSED
  PG->>D: WAL
  D->>K: sự kiện before/after
  K->>S: lượt xử lý kế tiếp (nhịp 5 giây)
  S->>S: MERGE vào Silver, ghép slot với vị trí máy bay
  S->>V: thêm cảnh báo, đóng cảnh báo hết hiệu lực
  R->>V: đọc 5 giây một lần
  R-->>N: hộp thoại cảnh báo
```

### 4.3. Không mất, không trùng

| Tình huống | Cách xử lý |
|---|---|
| Spark dừng giữa chừng | Checkpoint giữ vị trí đã đọc; chạy lại từ lượt chưa xong |
| Một lượt bị chạy lại | `MERGE` theo khóa, nên ghi hai lần cho kết quả như một lần |
| Sự kiện CDC cũ đến sau | So số thứ tự WAL (LSN), không ghi đè bản mới hơn |
| Bản ghi hỏng | Chuyển sang `adsb-dlq` kèm lý do, không làm dừng luồng |
| Dữ liệu ADS-B đến trễ | Watermark chờ tối đa 2 phút |
| Kafka xóa bản ghi khi Spark chưa đọc | Spark dừng và báo lỗi thay vì bỏ qua im lặng |

`verify.py bronze` kiểm tra mọi offset có mặt đúng một lần. `verify.py silver` so bốn bảng CDC với PostgreSQL.

### 4.4. Quy tắc cảnh báo

| Loại | Điều kiện |
|---|---|
| Đường băng không dùng được | Đường băng không mở mà còn slot đến trong 60 phút |
| Trùng slot | Hai slot cùng đường băng cách nhau dưới 120 giây |
| Xung đột ETA | Hai máy bay đang tiếp cận cùng đường băng có ETA cách nhau dưới 120 giây |
| Ùn tắc | Số máy bay đến trong 15 phút vượt năng lực; đóng đường băng thì ngưỡng tự giảm |
| Bay vòng chờ | Quay ít nhất 330° cùng chiều, giữ độ cao, trong bán kính 25 km |

OpenSky không cho biết điểm đến, nên "đang tiếp cận" là suy đoán từ khoảng cách, hướng bay, tốc độ và độ cao so với dốc hạ cánh 3°. Đánh giá trên máy bay đã biết nơi hạ cánh, dữ liệu thu ngày 31/12 mà quy tắc chưa từng thấy khi chọn ngưỡng:

| Sân bay | Độ chính xác | Độ bao phủ |
|---|---|---|
| KSAN | 76% | 77% |
| KLAX | 90% | 80% |

Độ chính xác là phần đúng trong số vị trí được đánh dấu. Độ bao phủ là phần được đánh dấu trong số vị trí của máy bay thật sự hạ cánh.

## 5. Lakehouse

| Tầng | Bảng | Phân vùng ẩn |
|---|---|---|
| Bronze | `kafka_events`, `bts_flights` | Ngày và topic; tháng nạp |
| Silver | `adsb_states`, `flights`, 4 bảng CDC | Ngày và sân bay; tháng nạp |
| Silver | `airports`, `runways`, `airlines`, `aircraft`, `airspaces`, `coordination_events` | – |
| Gold | 2 bảng fact, 5 bảng dimension | `fact_historical_flights` theo tháng |

- **ACID:** nhiều truy vấn cùng ghi mà người đọc không thấy dữ liệu dở dang.
- **Schema Evolution:** `verify.py schema` thêm, đổi tên, mở rộng kiểu cột mà file dữ liệu cũ không bị ghi lại.
- **Time Travel:** `verify.py audit` lấy một cảnh báo, tìm snapshot có hiệu lực đúng lúc đó, rồi dựng lại vị trí máy bay và trạng thái đường băng để so với hiện tại. Dùng cho điều tra sau sự cố. Snapshot được giữ 3 ngày.
- **Bảo trì:** 6 giờ một lần khi Airflow chạy, gộp file nhỏ, xóa snapshot cũ và file thừa.

### Mô hình Gold

```mermaid
erDiagram
  dim_date ||--o{ fact_historical_flights : date_key
  dim_airlines ||--o{ fact_historical_flights : airline_key
  dim_airports ||--o{ fact_historical_flights : "origin_key, dest_key"
  dim_aircraft ||--o{ fact_historical_flights : tail_number
  dim_date ||--o{ fact_coordination_events : date_key
  dim_airports ||--o{ fact_coordination_events : airport_key
  dim_runways ||--o{ fact_coordination_events : runway_key
```

- `fact_historical_flights`: mỗi dòng là một chặng bay theo lịch. Có cột trễ dây chuyền, tính từ chặng trước trong ngày của cùng tàu bay.
- `fact_coordination_events`: mỗi dòng là một cảnh báo, từ lúc phát hiện đến lúc kết thúc.

## 6. Đường lạnh và chất lượng dữ liệu

```mermaid
flowchart LR
  A[ingest_bts<br/>hằng tháng] -- Asset silver.flights --> E[sync_events] --> F[source_freshness] --> G1{silver_gate}
  G1 -- đạt --> DB[dbt_build<br/>gold_audit] --> G2{gold_gate}
  G2 -- đạt --> PU[publish<br/>gold]
  G1 -- không đạt --> X[Dừng, gold giữ bản cũ]
  G2 -- không đạt --> X
```

Đây là mẫu Write-Audit-Publish: dữ liệu mới được ghi vào `gold_audit`, kiểm tra xong mới chép sang `gold`. Người xem dashboard không bao giờ thấy dữ liệu chưa qua kiểm tra.

- **Chặn:** giá trị rỗng, tọa độ, tốc độ, trạng thái hợp lệ, khóa trùng, khóa ngoại, số dòng fact phải bằng Silver.
- **Chỉ cảnh báo:** bất thường về số lượng và độ trễ dữ liệu theo z-score (lệch hơn 3 độ lệch chuẩn), độ mới của ADS-B. Một ngày lễ ít chuyến không phải là lỗi nên không được chặn pipeline.

Ngày logic của Airflow quyết định tháng cần nạp, nên chạy lại hoặc chạy bù luôn cho cùng kết quả. Tác vụ nạp, xuất bản và bảo trì được thử lại 2 lần; các bước kiểm tra thì dừng ngay khi sai. Tác vụ hỏng được báo qua Discord.

**Nạp lịch sử và danh mục qua JDBC.** BTS, OurAirports, OpenFlights và FAA phát hành dưới dạng file. `batch.py` đưa chúng vào lakehouse qua hai bước:

1. Chép file vào PostgreSQL bằng lệnh `COPY`, giữ nguyên dạng chữ: `history.bts_flights` và 5 bảng trong schema `reference`.
2. Spark đọc các bảng này qua JDBC rồi ghi vào Iceberg. BTS được đọc bằng 4 kết nối, chia theo `partitionColumn=row_id` với `lowerBound` và `upperBound` là số dòng đầu và cuối của tháng. Danh mục nhỏ nên chỉ cần một kết nối.

- **Chọn 4 kết nối** vì Spark chạy trên 4 luồng; bài đo ở mục 8 cho thấy 8 kết nối không nhanh hơn đáng kể.
- **Bảng `UNLOGGED`:** PostgreSQL không ghi chúng vào WAL. Nếu ghi, một lần nạp lớn lúc Debezium đang tắt có thể làm WAL vượt giới hạn 2 GB và mất replication slot. Đổi lại, các bảng này bị làm rỗng nếu PostgreSQL dừng đột ngột; chạy lại `batch.py` là có lại từ file, còn dữ liệu trong lakehouse không bị ảnh hưởng.
- **Kiểm tra:** số dòng ở bronze phải bằng số dòng trong PostgreSQL, nếu không thì dừng trước khi ghi silver.

Ngoài ra, `sync_events` cũng dùng JDBC để đọc cảnh báo từ PostgreSQL theo mốc thay đổi gần nhất. Đi qua PostgreSQL tốn thêm một bước so với đọc thẳng file, nhưng đúng yêu cầu của Brief và giống trường hợp thực tế, khi dữ liệu lịch sử nằm trong cơ sở dữ liệu.

## 7. Phục vụ người dùng

| Ứng dụng | Đọc từ | Nội dung |
|---|---|---|
| Streamlit, tab radar | PostgreSQL serving | Bản đồ, vùng TMA và FIR, sự cố, chuyến sắp đến, mật độ, dòng thời gian |
| Streamlit, tab lịch sử | Trino | Đúng giờ, nguyên nhân trễ, trễ dây chuyền, đội tàu bay, có bộ lọc |
| Streamlit, tab chất lượng | PostgreSQL serving | Kết quả hai cổng kiểm tra |
| Superset | Trino | 8 biểu đồ phân tích |

Ở Mỹ, vùng tiếp cận (TMA) tương ứng vùng trời Class B quanh sân bay lớn, còn vùng thông báo bay (FIR) tương ứng vùng của một trung tâm kiểm soát đường dài (ARTCC). Cả hai sân bay đều thuộc trung tâm Los Angeles (ZLA).

## 8. Kết quả đo

| Nội dung | Kết quả |
|---|---|
| Đóng đường băng → có cảnh báo | Trung vị 7,4 giây, chậm nhất 8,6 giây (8 lần, 31/12/2026) |
| Mở đường băng → cảnh báo tự đóng | Trung vị 10,5 giây, chậm nhất 12,1 giây (8 lần, 31/12/2026) |
| Chạy liên tục phần radar | 65 phút (01/01/2027): không dịch vụ nào khởi động lại, RAM của Spark đi ngang trong khoảng 2,06–2,18 GB |
| Không mất, không trùng sau lượt chạy đó | `verify.py bronze` và `verify.py silver` đạt. 45 bản ghi mất từ tháng 12/2026 được ghi riêng trong `data/known_gaps.txt` |
| Nạp BTS và danh mục qua JDBC | 1.810.625 chuyến và 5 bảng danh mục giống hệt từng dòng so với khi đọc thẳng từ file (02/01/2027) |
| Spark tuning | [tuning_results.md](tuning_results.md) |
| Đọc PostgreSQL song song bằng Spark JDBC | [jdbc_results.md](jdbc_results.md) |
| Sqoop so với Spark JDBC, MapReduce so với PySpark | [hadoop_results.md](hadoop_results.md) |

Các số dưới đây là trung vị của 3 lần chạy trên 1.810.625 chuyến bay. Hai file kết quả được đo ở hai thời điểm khác nhau, nên chỉ so sánh trong cùng một bảng.

**Tối ưu Spark**

| Kỹ thuật | Trước | Sau | Nhận xét |
|---|---|---|---|
| AQE gộp phân vùng khi gom nhóm | 0,77 giây | 0,36 giây | Bớt tác vụ nhỏ |
| AQE cho phép ghép lệch | 9,31 giây | 7,92 giây | Có ích nhưng ít |
| Salting cho phép ghép lệch | 9,31 giây | 6,61 giây | Phân vùng lớn nhất từ 44,9 còn 3,2 lần trung bình |
| Broadcast Join | 9,31 giây | 0,87 giây | Tốt nhất, vì bảng sân bay nhỏ nên không cần shuffle |
| `persist()` khi dùng lại 3 lần | 50,72 giây | 34,51 giây | Chỉ tính bước nặng một lần |

`coalesce` nhanh hơn `repartition` khi chỉ gộp bớt file (0,31 so với 2,29 giây), nhưng chậm gấp đôi khi phía trước là bước tính nặng (43,07 so với 20,93 giây), vì nó ép bước đó chạy trên một luồng.

**Công cụ Hadoop so với Spark**

| Việc | Hadoop | Spark |
|---|---|---|
| Chép bảng PostgreSQL sang HDFS | Sqoop nhanh nhất 30,7 giây (`-m 1`) | 2,5 giây (4 kết nối) |
| Gom nhóm theo sân bay | MapReduce 27,5 giây (có combiner) | 19,5 giây, trong đó 8,4 giây là tính toán |

Combiner giảm số bản ghi qua shuffle từ 1.769.836 xuống 1.017. Trên dữ liệu cỡ này, Hadoop tốn phần lớn thời gian để khởi động tiến trình. Kết quả không nói lên điều gì về dữ liệu lớn hơn nhiều lần hoặc chạy trên nhiều máy. Thời gian của Sqoop gồm cả khởi động job, còn Spark JDBC đo trong phiên đã mở.

## 9. Giới hạn đã biết

- **Một máy.** Ba broker Kafka nằm trên cùng máy, nên replication chỉ chống được hỏng tiến trình, không chống được hỏng máy.
- **Catalog Iceberg dùng SQLite** với một kết nối. Đủ cho demo; triển khai thật cần catalog chạy trên PostgreSQL.
- **Xuất bản Gold theo từng bảng.** Mỗi bảng được thay trọn vẹn, nhưng trong vài giây có thể thấy bảng này mới, bảng kia cũ.
- **ETA tính theo đường thẳng** với tốc độ hiện tại. Ngưỡng năng lực là giá trị demo.
- **Không có đăng nhập** ở Airflow và Trino. Các cổng chỉ mở cho máy chạy.
- **Hạn mức OpenSky:** khoảng 5,5 giờ dữ liệu trực tiếp mỗi ngày với tài khoản miễn phí, 30 phút nếu không có tài khoản. Hết hạn mức thì phát lại dữ liệu đã lưu.
- **Chưa thử trên Mac/Linux.**

## 10. Khác với Project Brief

| Trong Brief | Đang làm | Lý do |
|---|---|---|
| HDFS/Hive hoặc S3 | S3 (SeaweedFS) | Brief cho chọn một; HDFS chỉ dùng trong bài đo |
| Sqoop, MapReduce | Chỉ chạy trong bài đo, không thuộc pipeline | Brief ghi là tùy chọn; Sqoop đã ngừng phát triển |
| Danh mục qua Bronze | Nạp thẳng vào Silver | Bản nguyên gốc đã nằm trong repo và trong PostgreSQL (`reference`) |
| DuckDB, Power BI | Không dùng | Brief ghi là thay thế; đã có Trino và Superset |
