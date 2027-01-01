# Sqoop so với Spark JDBC, MapReduce so với PySpark

Đo bằng `lakehouse/hadoop/benchmark.py`: 1,810,625 chuyến bay BTS, trung vị của 3 lần. Một máy, HDFS và YARN chạy trong cùng container
với Spark `local[4]`. Đây là so sánh trên dữ liệu nhỏ: phần lớn thời gian của Hadoop là khởi động tiến trình cho từng tác vụ.

## Chép bảng PostgreSQL sang HDFS (CSV)

| Cách nạp | Trung vị (s) | Nhanh nhất – chậm nhất (s) |
|---|---|---|
| Sqoop, `-m 1` | 30.7 | 28.1 – 34.0 |
| Sqoop, `-m 2` | 32.0 | 30.6 – 33.7 |
| Sqoop, `-m 4` | 39.7 | 38.1 – 40.4 |
| Sqoop, `-m 8` | 68.0 | 65.2 – 68.2 |
| Spark JDBC, `numPartitions=1` | 4.1 | 4.0 – 8.9 |
| Spark JDBC, `numPartitions=2` | 3.0 | 2.6 – 3.2 |
| Spark JDBC, `numPartitions=4` | 2.5 | 2.5 – 2.6 |
| Spark JDBC, `numPartitions=8` | 2.6 | 2.5 – 2.6 |

Sqoop tính cả job (sinh code Java, xin tài nguyên YARN). Spark JDBC chỉ tính phần đọc và ghi, trong một phiên Spark đã mở.
Tăng `-m` làm Sqoop chậm đi: mỗi tác vụ map là một tiến trình Java mới, và 8 tiến trình tranh nhau 4 CPU. Spark chia việc cho các luồng trong một tiến trình đã mở.
Dữ liệu trên HDFS của từng cấu hình đều khớp file gốc: số dòng, tổng `id`, số chuyến có độ trễ và tổng độ trễ.

## Đếm chuyến và cộng độ trễ theo sân bay đi

| Cách tính | Trung vị (s) | Nhanh nhất – chậm nhất (s) | Bản ghi qua shuffle | Shuffle (KB) |
|---|---|---|---|---|
| MapReduce, không combiner | 28.7 | 28.5 – 29.3 | 1,769,836 | 19,558 |
| MapReduce, có combiner | 27.5 | 27.2 – 27.6 | 1,017 | 15 |
| PySpark, kể cả khởi động Spark | 19.5 | 17.0 – 19.6 | 1,348 | 26 |
| PySpark, chỉ tính job | 8.4 | 7.5 – 9.0 | 1,348 | 26 |

Combiner cộng dồn ngay sau map nên giảm số bản ghi phải chuyển sang reducer. Spark tự làm việc này (partial aggregation).
Các cách đều ra cùng kết quả cho 355 sân bay.
