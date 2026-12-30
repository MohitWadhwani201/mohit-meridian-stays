-- Parameters:
-- :country STRING
-- :from_date DATE
-- :to_date DATE

SELECT
    MEASURE(gross_booking_value) AS gross_booking_value,
    MEASURE(nights) AS nights,
    MEASURE(average_daily_rate) AS average_daily_rate,
    MEASURE(occupancy_rate) AS occupancy_rate,
    MEASURE(cancellation_rate) AS cancellation_rate,
    MEASURE(paid_vs_booked_gap) AS paid_vs_booked_gap
FROM gold.mv_booking_performance
WHERE country = :country
  AND booking_date >= :from_date
  AND booking_date < :to_date;