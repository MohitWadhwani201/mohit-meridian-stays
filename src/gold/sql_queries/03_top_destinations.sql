-- Typed parameters: :top_n (INT), :from_date (DATE), :to_date (DATE)
SELECT country, city, SUM(total_amount) AS gross_booking_value, COUNT(DISTINCT booking_id) AS bookings
FROM meridian_t12_dev.gold.fct_bookings
WHERE check_in >= :from_date AND check_in < :to_date
GROUP BY country, city
ORDER BY gross_booking_value DESC
LIMIT :top_n;
