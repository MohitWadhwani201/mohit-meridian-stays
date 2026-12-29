# Lakeflow Designer — Package 12 Visual Data Prep

**Analyst question:** Revenue by property type and month for top destinations.

**Input:** Silver only — `silver.bookings`, `silver.properties_scd2` (current version for this prep), and `silver.cities`.

**Parameter:** `top_destination_count` (integer, default 10).

**Operators (at least four distinct types):**
1. Input: Silver bookings, properties and cities.
2. Filter: valid bookings with positive stay duration; exclude cancelled bookings for revenue ranking (documented business choice).
3. Join: booking → property → city using property_id and city_id.
4. Derive columns: booking_month = first day of month; revenue = total_amount.
5. Aggregate: group by country, city, property_type, booking_month; calculate gross_booking_value and booking_count.
6. Rank/Sort: rank destinations by total gross booking value; keep top N using `top_destination_count`.
7. Output: `gold.vdp_revenue_property_type_month`.

**Important:** The current `.designer.ipynb` export format is managed by Lakeflow Designer. Keep one canonical dev canvas file. Reopen it in Designer, change inputs to Silver, recreate the operators above, set the parameter, and publish the output. Do not hand-edit undocumented canvas internals and claim the canvas is deployed.

Reference SQL (for validating the canvas output):

```sql
WITH current_properties AS (
  SELECT * FROM ${catalog}.silver.properties_scd2 WHERE __END_AT IS NULL
), base AS (
  SELECT c.country, c.city, p.property_type,
         date_trunc('MONTH', b.created_at) AS booking_month,
         b.booking_id, b.total_amount
  FROM ${catalog}.silver.bookings b
  JOIN current_properties p ON b.property_id = p.property_id
  JOIN ${catalog}.silver.cities c ON p.city_id = c.city_id
  WHERE lower(coalesce(b.status,'')) <> 'cancelled'
    AND b.check_out > b.check_in
), ranked AS (
  SELECT country, city, property_type, booking_month,
         SUM(total_amount) AS gross_booking_value,
         COUNT(DISTINCT booking_id) AS booking_count,
         DENSE_RANK() OVER (ORDER BY SUM(total_amount) DESC) AS destination_rank
  FROM base
  GROUP BY country, city, property_type, booking_month
)
SELECT * FROM ranked WHERE destination_rank <= :top_destination_count;
```
