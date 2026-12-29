# Lakeflow Designer — Visual Data Prep Specification

> **Status:** Manual UI step required. Lakeflow Designer Visual Data Prep workflows are created in the Databricks UI and cannot be fully provisioned via DAB YAML alone.

## Analyst Question
"For a given minimum stay duration (`min_nights` parameter), which cities generate the highest non-cancelled booking value and average guests per booking?"

## Target Output Table
`<catalog>.gold.vdp_city_booking_summary`

## Recommended Visual Operators (4+ distinct operator types)
1. **Input**: `${catalog}.gold.fct_bookings` and `${catalog}.gold.dim_city`
2. **Filter** (using parameter `min_nights`, default `1`): `is_cancelled = 0 AND stay_nights >= :min_nights`
3. **Join** (Left): `fct_bookings.city_id = dim_city.city_id`
4. **Aggregate**: Group by `city_id`, `city`, `country`:
   - `SUM(total_amount)` as `total_revenue`
   - `COUNT(DISTINCT booking_id)` as `completed_bookings`
   - `AVG(guests_count)` as `avg_guests`
5. **Sort**: `total_revenue DESC`
6. **Output**: Write to `${catalog}.gold.vdp_city_booking_summary`

## Equivalent SQL Reference
```sql
CREATE OR REPLACE TABLE ${catalog}.gold.vdp_city_booking_summary AS
SELECT
  c.city_id,
  c.city,
  c.country,
  COUNT(DISTINCT b.booking_id) AS completed_bookings,
  SUM(b.total_amount) AS total_revenue,
  SUM(b.guests_count) / NULLIF(COUNT(b.guests_count), 0) AS avg_guests
FROM ${catalog}.gold.fct_bookings b
LEFT JOIN ${catalog}.gold.dim_city c
  ON b.city_id = c.city_id
WHERE b.is_cancelled = 0
  AND b.stay_nights >= 1
GROUP BY c.city_id, c.city, c.country
ORDER BY total_revenue DESC;
```
