ALTER SESSION SET TIMEZONE = 'Europe/Warsaw';
-- Lineage z Snowflake (Horizon): w górę od tabel gold/silver
SELECT source_object_domain, source_object_name, target_object_domain, target_object_name, distance FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('LAKEHOUSE.GOLD.CUSTOMER_LTV', 'TABLE', 'UPSTREAM', 5)) ORDER BY distance;
SELECT source_object_domain, source_object_name, target_object_domain, target_object_name, distance FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('LAKEHOUSE.SILVER.CUSTOMERS_CURRENT', 'TABLE', 'UPSTREAM', 5)) ORDER BY distance;
SELECT source_object_domain, source_object_name, target_object_domain, target_object_name, distance FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('LAKEHOUSE.GOLD.ORDERS_BY_COUNTRY_STATUS_RT', 'TABLE', 'UPSTREAM', 5)) ORDER BY distance;
SELECT source_object_domain, source_object_name, target_object_domain, target_object_name, distance FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('LAKEHOUSE.GOLD.RETURN_RATES', 'TABLE', 'UPSTREAM', 5)) ORDER BY distance;
-- Tagi PII: email (batch)
SELECT 'BRONZE.CUSTOMERS_RAW' t, column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.BRONZE.CUSTOMERS_RAW', 'TABLE')) WHERE tag_name = 'PII_TYPE'
UNION ALL SELECT 'SILVER.CUSTOMERS_SCD2', column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.SILVER.CUSTOMERS_SCD2', 'TABLE')) WHERE tag_name = 'PII_TYPE'
UNION ALL SELECT 'SILVER.CUSTOMERS_CURRENT', column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.SILVER.CUSTOMERS_CURRENT', 'TABLE')) WHERE tag_name = 'PII_TYPE'
UNION ALL SELECT 'GOLD.CUSTOMER_LTV', column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.GOLD.CUSTOMER_LTV', 'TABLE')) WHERE tag_name = 'PII_TYPE'
ORDER BY 1, 2;
-- Tagi PII: ip_address (streaming)
SELECT 'BRONZE.ORDERS_EVENTS' t, column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.BRONZE.ORDERS_EVENTS', 'TABLE')) WHERE tag_name = 'PII_TYPE'
UNION ALL SELECT 'SILVER.ORDERS_LATEST', column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.SILVER.ORDERS_LATEST', 'TABLE')) WHERE tag_name = 'PII_TYPE'
UNION ALL SELECT 'SILVER.CLICKSTREAM', column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.SILVER.CLICKSTREAM', 'TABLE')) WHERE tag_name = 'PII_TYPE'
UNION ALL SELECT 'GOLD.ORDERS_BY_COUNTRY_STATUS_RT', column_name, tag_value, apply_method, level FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('LAKEHOUSE.GOLD.ORDERS_BY_COUNTRY_STATUS_RT', 'TABLE')) WHERE tag_name = 'PII_TYPE'
ORDER BY 1, 2;
-- Gdzie działa maskowanie: polityki przypięte do tagu
SELECT policy_name, policy_kind, ref_entity_name, ref_column_name, tag_name FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.POLICY_REFERENCES(REF_ENTITY_NAME => 'LAKEHOUSE.SILVER.CUSTOMERS_CURRENT', REF_ENTITY_DOMAIN => 'TABLE')) ORDER BY 3, 4;
SELECT policy_name, policy_kind, ref_entity_name, ref_column_name, tag_name FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.POLICY_REFERENCES(REF_ENTITY_NAME => 'LAKEHOUSE.SILVER.ORDERS_LATEST', REF_ENTITY_DOMAIN => 'TABLE')) ORDER BY 3, 4;
-- Dynamic tables: lag, tryb, magazyn
SHOW DYNAMIC TABLES IN DATABASE LAKEHOUSE;
SELECT "schema_name", "name", "target_lag", "refresh_mode", "warehouse", "scheduling_state" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
-- Pipe'y
SHOW PIPES IN DATABASE LAKEHOUSE;
SELECT "name", "owner", "notification_channel", "comment" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
