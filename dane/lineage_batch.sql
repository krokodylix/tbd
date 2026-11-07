-- Zadanie 1, ścieżka batch: śledzenie zmiany klienta C001701 (strefa czasowa Europe/Warsaw)
ALTER SESSION SET TIMEZONE = 'Europe/Warsaw';
-- 1) bronze: wszystkie wersje klienta (plik, czas wersji ze źródła, czas wczytania przez Snowpipe)
SELECT customer_id, updated_at, _file, _ingested_at, country FROM LAKEHOUSE.BRONZE.CUSTOMERS_RAW WHERE customer_id = 'C001701' ORDER BY updated_at;
-- 2) Snowpipe: historia ładowania pliku z ostatnią wersją
SELECT file_name, pipe_received_time, last_load_time, row_count, status
FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.COPY_HISTORY(TABLE_NAME => 'LAKEHOUSE.BRONZE.CUSTOMERS_RAW', START_TIME => DATEADD(hour, -3, CURRENT_TIMESTAMP())))
WHERE file_name IN (SELECT SPLIT_PART(_file, '/', 2) FROM LAKEHOUSE.BRONZE.CUSTOMERS_RAW WHERE customer_id = 'C001701') ORDER BY last_load_time;
-- 3) silver SCD2 (dbt): historia wersji
SELECT customer_id, valid_from, valid_to, is_current, country FROM LAKEHOUSE.SILVER.CUSTOMERS_SCD2 WHERE customer_id = 'C001701' ORDER BY valid_from;
-- 4) silver current (dbt)
SELECT customer_id, updated_at, city, country FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT WHERE customer_id = 'C001701';
-- 5) gold: klucz pseudonimowy tego klienta (salt z dbt_project.yml)
SELECT customer_key, country, order_count, ltv, first_order_at, last_order_at FROM LAKEHOUSE.GOLD.CUSTOMER_LTV WHERE customer_key = SHA2('C001701' || 'tbd-2026', 256);
-- 6) task dbt: przebiegi
SELECT name, state, scheduled_time, query_start_time, completed_time, DATEDIFF('second', query_start_time, completed_time) AS sekundy
FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'RUN_DBT', SCHEDULED_TIME_RANGE_START => DATEADD(hour, -3, CURRENT_TIMESTAMP()))) ORDER BY scheduled_time;
-- 7) opóźnienia Snowpipe dla wszystkich plików klientów: odbiór powiadomienia -> załadowanie
SELECT COUNT(*) AS pliki, ROUND(AVG(DATEDIFF('second', pipe_received_time, last_load_time))) AS sr_s, MAX(DATEDIFF('second', pipe_received_time, last_load_time)) AS max_s
FROM TABLE(LAKEHOUSE.INFORMATION_SCHEMA.COPY_HISTORY(TABLE_NAME => 'LAKEHOUSE.BRONZE.CUSTOMERS_RAW', START_TIME => DATEADD(hour, -3, CURRENT_TIMESTAMP())));
-- 8) GCS: czas utworzenia plików z tym klientem (uzupełnione z gcloud storage ls -l)
