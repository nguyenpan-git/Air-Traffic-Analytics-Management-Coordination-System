SELECT CAST(date_format(d, '%Y%m%d') AS integer) AS date_key, d AS date_day, year(d) AS year, month(d) AS month,
    day_of_week(d) AS iso_day_of_week, day_of_week(d) >= 6 AS is_weekend
FROM UNNEST(sequence(DATE '2024-01-01', DATE '2028-12-31')) AS t(d)
