-- Parameters:
-- :country STRING
-- :from_date DATE
-- :to_date DATE

SELECT
    country,
    city,
    MEASURE(gross_booking_value) AS gross_booking_value,
    MEASURE(nights) AS booked_nights,
    MEASURE(average_daily_rate) AS average_daily_rate
FROM gold.mv_booking_performance
WHERE country = :country
  AND booking_date >= :from_date
  AND booking_date < :to_date
GROUP BY country, city
ORDER BY gross_booking_value DESC;