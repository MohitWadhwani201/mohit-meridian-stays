# AI/BI Business KPI Dashboard — Build and publish in workspace

Dashboard name: **Meridian Stays — Booking Revenue & Occupancy**. Main dataset: `gold.mv_booking_performance`.

Create in the AI/BI dashboard UI (export the resulting dashboard as `.lvdash.json` into this folder after saving):

- Parameter: booking date range (DATE) and optional country (STRING).
- Filter: country/city hierarchy (must respect attached row filters).
- Four KPI counters minimum: gross booking value, nights, ADR, occupancy rate; also show cancellation rate and paid-vs-booked gap.
- Monthly trend: gross booking value and nights by booking month.
- Geography breakdown: country → city, with row filter preserved.
- Detail table: booking_id, check_in, check_out, city, property_type, total_amount, paid_amount, reconciliation_status.
- Text box: definitions and ratio-of-sums formulas for all six KPIs.

Publish with viewer identity/credentials so Unity Catalog row filters and masks execute as the viewer. Do not publish using embedded owner credentials if that would bypass viewer entitlements. Verify with a restricted principal/group by comparing the same query before and after entitlement changes. Schedule refresh only after validating the SQL warehouse quota and dashboard access.

The dashboard JSON export is intentionally a UI-generated artifact: do not fabricate a `.lvdash.json` structure by hand. Once the dashboard is created in Databricks, commit the exported JSON and add it as a bundle dashboard resource using the current bundle schema.
