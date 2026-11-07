-- Zadanie 1, ścieżka streaming: zamówienie O-20261107140216-59345 (strefa czasowa Europe/Warsaw)
ALTER SESSION SET TIMEZONE = 'Europe/Warsaw';
-- 1) bronze: zdarzenia cyklu życia (event_ts = czas generatora w UTC, _ingested_at = publish_time z Pub/Sub)
SELECT event_id, event_type, event_ts, _ingested_at, shipping_country, total_amount FROM LAKEHOUSE.BRONZE.ORDERS_EVENTS WHERE order_id = 'O-20261107140216-59345' ORDER BY event_ts;
-- 2) silver (dynamic table): jeden wiersz, ostatni status
SELECT order_id, status, status_ts, shipping_country, total_amount FROM LAKEHOUSE.SILVER.ORDERS_LATEST WHERE order_id = 'O-20261107140216-59345';
-- 3) gold (dynamic table): agregat, do którego wpada to zamówienie
SELECT * FROM LAKEHOUSE.GOLD.ORDERS_BY_COUNTRY_STATUS_RT WHERE (shipping_country, status) IN (SELECT shipping_country, status FROM LAKEHOUSE.SILVER.ORDERS_LATEST WHERE order_id = 'O-20261107140216-59345');
-- 4) gold dbt (batch nad tym samym bronze): CUSTOMER_LTV tego klienta
SELECT g.customer_key, g.country, g.order_count, g.ltv FROM LAKEHOUSE.GOLD.CUSTOMER_LTV g
WHERE g.customer_key IN (SELECT SHA2(customer_id || 'tbd-2026', 256) FROM LAKEHOUSE.BRONZE.ORDERS_EVENTS WHERE order_id = 'O-20261107140216-59345');
-- 5) odświeżenia dynamic tables po publikacji ostatniego zdarzenia
SELECT name, state, refresh_action, data_timestamp, refresh_start_time, refresh_end_time, DATEDIFF('second', refresh_start_time, refresh_end_time) AS sekundy
FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(DATA_TIMESTAMP_START => '2026-11-07 15:00:00 +01:00'::TIMESTAMP_LTZ))
WHERE name IN ('ORDERS_LATEST', 'ORDERS_BY_COUNTRY_STATUS_RT') ORDER BY data_timestamp, name LIMIT 12;
-- 6) statystyka odświeżeń z ostatnich 2 godzin
SELECT name, COUNT(*) odswiezen, ROUND(AVG(DATEDIFF('second', refresh_start_time, refresh_end_time))) sr_czas_s,
       ROUND(AVG(DATEDIFF('second', data_timestamp, refresh_end_time))) sr_opoznienie_s
FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(DATA_TIMESTAMP_START => DATEADD(hour, -2, CURRENT_TIMESTAMP())))
WHERE state = 'SUCCEEDED' GROUP BY name ORDER BY name;
-- 7) duplikaty: bronze vs silver (deduplikacja po event_id)
SELECT 'ORDERS_EVENTS' tabela, COUNT(*) wierszy, COUNT(DISTINCT event_id) unikalnych_event_id, COUNT(*) - COUNT(DISTINCT event_id) duplikatow FROM LAKEHOUSE.BRONZE.ORDERS_EVENTS
UNION ALL SELECT 'CLICKSTREAM_EVENTS', COUNT(*), COUNT(DISTINCT event_id), COUNT(*) - COUNT(DISTINCT event_id) FROM LAKEHOUSE.BRONZE.CLICKSTREAM_EVENTS
UNION ALL SELECT 'CUSTOMERS_RAW (klucz customer_id+updated_at)', COUNT(*), COUNT(DISTINCT customer_id, updated_at), COUNT(*) - COUNT(DISTINCT customer_id, updated_at) FROM LAKEHOUSE.BRONZE.CUSTOMERS_RAW;
-- 8) format tabel: wszystkie warstwy to Iceberg
SHOW ICEBERG TABLES IN DATABASE LAKEHOUSE;
SELECT "schema_name", "name", "external_volume_name", "catalog_name", "base_location" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) ORDER BY 1, 2;
