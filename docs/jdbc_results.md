# Kết quả đọc PostgreSQL song song bằng Spark JDBC

Đo bằng `lakehouse/jdbc_benchmark.py`, Spark `local[4]`, trung vị của 3 lần. Bảng nguồn: 1,810,625 chuyến bay BTS trong PostgreSQL.
`partitionColumn=id`, `lowerBound=1`, `upperBound=1810626`, `fetchsize=10000`.

| numPartitions | Trung vị (s) | Nhanh nhất – chậm nhất (s) | So với 1 kết nối |
|---|---|---|---|
| 1 | 2.40 | 2.08 – 2.61 | 1.0 lần |
| 2 | 1.79 | 1.44 – 1.93 | 1.3 lần |
| 4 | 1.03 | 0.99 – 1.51 | 2.3 lần |
| 8 | 0.96 | 0.96 – 1.04 | 2.5 lần |

Mọi trường hợp đều đọc đủ số dòng, không trùng `id`, và tổng `arr_delay_min` khớp với PostgreSQL.
