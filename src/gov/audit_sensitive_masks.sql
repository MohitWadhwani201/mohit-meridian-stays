-- Run in the project catalog's INFORMATION_SCHEMA. Replace ${catalog} with meridian_t12_dev/test/prod.
SELECT ct.schema_name, ct.table_name, ct.column_name, ct.tag_name, ct.tag_value
FROM ${catalog}.information_schema.column_tags ct
LEFT JOIN ${catalog}.information_schema.column_masks cm
  ON ct.catalog_name = cm.table_catalog
 AND ct.schema_name = cm.table_schema
 AND ct.table_name = cm.table_name
 AND ct.column_name = cm.column_name
WHERE ct.tag_name = 'sensitivity'
  AND lower(ct.tag_value) IN ('confidential','financial','pii','restricted')
  AND cm.column_name IS NULL
ORDER BY ct.schema_name, ct.table_name, ct.column_name;
