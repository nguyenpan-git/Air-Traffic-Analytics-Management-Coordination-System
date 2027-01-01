# Kết quả Spark tuning

Đo bằng `lakehouse/tuning.py`, Spark `local[4]`, trung vị của 3 lần. BTS: 1,810,625 chuyến; bảng join: 8,794 sân bay.
Dữ liệu lệch được tạo có chủ đích: chuyến từ ORD lặp 40 lần, thành 5,652,047 dòng, trong đó 70% cùng một khóa.

| Trường hợp | Trung vị (s) | Nhanh nhất – chậm nhất (s) |
|---|---|---|
| Aggregation, 64 shuffle partitions, AQE off | 0.77 | 0.70 – 1.39 |
| Aggregation, AQE on (partition coalescing) | 0.36 | 0.34 – 0.42 |
| Skewed sort-merge join, no tuning | 9.31 | 9.00 – 9.82 |
| Skewed sort-merge join, AQE skew join | 7.92 | 6.82 – 8.26 |
| Skewed sort-merge join, salted (16 salts) | 6.61 | 5.64 – 6.76 |
| Skewed join, broadcast | 0.87 | 0.86 – 1.79 |
| Heavy step, then repartition(1) | 20.93 | 20.88 – 21.02 |
| Heavy step, then coalesce(1) | 43.07 | 42.62 – 44.84 |
| Light step, then repartition(4) | 2.29 | 2.28 – 4.29 |
| Light step, then coalesce(4) | 0.31 | 0.31 – 0.34 |
| Heavy result used 3 times, no cache | 50.72 | 50.71 – 54.67 |
| Heavy result used 3 times, persist() | 34.51 | 29.59 – 36.98 |

Phân vùng lớn nhất so với trung bình: 44.9 lần khi không salt, 3.2 lần khi salt.

`coalesce` không shuffle nên nhanh khi chỉ cần gộp bớt file, nhưng `coalesce(1)` cũng ép bước tính nặng phía trước chạy trên một luồng.
`repartition` tốn một lần shuffle, đổi lại bước tính phía trước vẫn chạy song song và các phân vùng đều nhau.
