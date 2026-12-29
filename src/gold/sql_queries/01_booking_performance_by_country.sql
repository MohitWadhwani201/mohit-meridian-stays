-- Typed parameters: :country (STRING), :from_date (DATE), :to_date (DATE)
SELECT country, COUNT(DISTINCT booking_id) AS bookings, SUM(total_amount) AS gross_booking_value, SUM(stay_nights) AS nights, SUM(total_amount) / NULLIF(SUM(stay_nights),0) AS adr
FROM meridian_t12_dev.gold.fct_bookings
WHERE country = :country AND check_in >= :from_date AND check_in < :to_date
GROUP BY country;
