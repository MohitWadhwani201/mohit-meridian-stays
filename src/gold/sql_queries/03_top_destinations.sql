-- Parameters:
-- :top_n INT
-- :from_date DATE
-- :to_date DATE

SELECT
    country,
    city,
    MEASURE(gross_booking_value) AS gross_booking_value,
    MEASURE(nights) AS booked_nights
FROM gold.mv_booking_performance
WHERE booking_date >= :from_date
  AND booking_date < :to_date
GROUP BY country, city
ORDER BY gross_booking_value DESC
LIMIT :top_n;