# Kết quả Spark tuning

Đo bằng `lakehouse/tuning.py`, Spark `local[4]`, trung vị của 3 lần. BTS: 1,810,625 chuyến; bảng join: 8,794 sân bay.
Dữ liệu lệch được tạo có chủ đích: chuyến từ ORD lặp 40 lần, thành 5,652,047 dòng, trong đó 70% cùng một khóa.

| Trường hợp | Trung vị (s) | Nhanh nhất – chậm nhất (s) |
|---|---|---|
| Aggregation, 64 shuffle partitions, AQE off | 0.39 | 0.30 – 0.56 |
| Aggregation, AQE on (partition coalescing) | 0.26 | 0.24 – 0.26 |
| Skewed sort-merge join, no tuning | 6.18 | 5.45 – 6.21 |
| Skewed sort-merge join, AQE skew join | 5.91 | 4.56 – 6.08 |
| Skewed sort-merge join, salted (16 salts) | 3.60 | 2.94 – 4.11 |
| Skewed join, broadcast | 0.71 | 0.63 – 1.03 |

Phân vùng lớn nhất so với trung bình: 44.9 lần khi không salt, 3.2 lần khi salt.
