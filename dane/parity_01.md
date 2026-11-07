# Parity: Snowflake vs Spark vs DuckDB (wykonano 2026-11-07 15:13:36 UTC, w kontenerze labu)

## `rt_by_country_status`: IDENTYCZNE we wszystkich trzech silnikach
```sql
SELECT shipping_country, status, order_count, revenue FROM <katalog>.GOLD.ORDERS_BY_COUNTRY_STATUS_RT ORDER BY shipping_country, status
```
Wierszy: Snowflake 15, Spark 15, DuckDB 15.

**Snowflake** (pierwsze 15 wierszy)

| SHIPPING_COUNTRY | STATUS | ORDER_COUNT | REVENUE |
|---|---|---|---|
| DE | cancelled | 48 | 20125.40 |
| DE | delivered | 393 | 177411.40 |
| DE | paid | 17 | 5880.36 |
| DE | placed | 1 | 141.78 |
| DE | shipped | 34 | 14776.00 |
| NL | cancelled | 52 | 22735.13 |
| NL | delivered | 358 | 146999.28 |
| NL | paid | 17 | 6580.47 |
| NL | placed | 5 | 2577.64 |
| NL | shipped | 19 | 8916.22 |
| PL | cancelled | 38 | 15520.36 |
| PL | delivered | 328 | 137625.26 |
| PL | paid | 14 | 5583.09 |
| PL | placed | 5 | 1374.69 |
| PL | shipped | 32 | 14789.31 |

**Spark (Horizon)** (pierwsze 15 wierszy)

| shipping_country | status | order_count | revenue |
|---|---|---|---|
| DE | cancelled | 48 | 20125.40 |
| DE | delivered | 393 | 177411.40 |
| DE | paid | 17 | 5880.36 |
| DE | placed | 1 | 141.78 |
| DE | shipped | 34 | 14776.00 |
| NL | cancelled | 52 | 22735.13 |
| NL | delivered | 358 | 146999.28 |
| NL | paid | 17 | 6580.47 |
| NL | placed | 5 | 2577.64 |
| NL | shipped | 19 | 8916.22 |
| PL | cancelled | 38 | 15520.36 |
| PL | delivered | 328 | 137625.26 |
| PL | paid | 14 | 5583.09 |
| PL | placed | 5 | 1374.69 |
| PL | shipped | 32 | 14789.31 |

**DuckDB (Horizon)** (pierwsze 15 wierszy)

| SHIPPING_COUNTRY | STATUS | ORDER_COUNT | REVENUE |
|---|---|---|---|
| DE | cancelled | 48.0 | 20125.4 |
| DE | delivered | 393.0 | 177411.4 |
| DE | paid | 17.0 | 5880.36 |
| DE | placed | 1.0 | 141.78 |
| DE | shipped | 34.0 | 14776.0 |
| NL | cancelled | 52.0 | 22735.13 |
| NL | delivered | 358.0 | 146999.28 |
| NL | paid | 17.0 | 6580.47 |
| NL | placed | 5.0 | 2577.64 |
| NL | shipped | 19.0 | 8916.22 |
| PL | cancelled | 38.0 | 15520.36 |
| PL | delivered | 328.0 | 137625.26 |
| PL | paid | 14.0 | 5583.09 |
| PL | placed | 5.0 | 1374.69 |
| PL | shipped | 32.0 | 14789.31 |

## `daily_sales`: IDENTYCZNE we wszystkich trzech silnikach
```sql
SELECT order_date, category, orders, units, revenue FROM <katalog>.GOLD.DAILY_SALES_BY_CATEGORY ORDER BY order_date, category
```
Wierszy: Snowflake 8, Spark 8, DuckDB 8.

**Snowflake** (pierwsze 8 wierszy)

| ORDER_DATE | CATEGORY | ORDERS | UNITS | REVENUE |
|---|---|---|---|---|
| 2026-11-07 | beauty | 227 | 487 | 46553.82 |
| 2026-11-07 | books | 254 | 538 | 54100.62 |
| 2026-11-07 | electronics | 240 | 510 | 54277.66 |
| 2026-11-07 | fashion | 264 | 598 | 60946.00 |
| 2026-11-07 | garden | 229 | 489 | 51329.58 |
| 2026-11-07 | home | 280 | 607 | 77069.91 |
| 2026-11-07 | sports | 293 | 644 | 71125.51 |
| 2026-11-07 | toys | 349 | 802 | 93477.93 |

**Spark (Horizon)** (pierwsze 8 wierszy)

| order_date | category | orders | units | revenue |
|---|---|---|---|---|
| 2026-11-07 | beauty | 227 | 487 | 46553.82 |
| 2026-11-07 | books | 254 | 538 | 54100.62 |
| 2026-11-07 | electronics | 240 | 510 | 54277.66 |
| 2026-11-07 | fashion | 264 | 598 | 60946.00 |
| 2026-11-07 | garden | 229 | 489 | 51329.58 |
| 2026-11-07 | home | 280 | 607 | 77069.91 |
| 2026-11-07 | sports | 293 | 644 | 71125.51 |
| 2026-11-07 | toys | 349 | 802 | 93477.93 |

**DuckDB (Horizon)** (pierwsze 8 wierszy)

| ORDER_DATE | CATEGORY | ORDERS | UNITS | REVENUE |
|---|---|---|---|---|
| 2026-11-07 00:00:00 | beauty | 227.0 | 487.0 | 46553.82 |
| 2026-11-07 00:00:00 | books | 254.0 | 538.0 | 54100.62 |
| 2026-11-07 00:00:00 | electronics | 240.0 | 510.0 | 54277.66 |
| 2026-11-07 00:00:00 | fashion | 264.0 | 598.0 | 60946.0 |
| 2026-11-07 00:00:00 | garden | 229.0 | 489.0 | 51329.58 |
| 2026-11-07 00:00:00 | home | 280.0 | 607.0 | 77069.91 |
| 2026-11-07 00:00:00 | sports | 293.0 | 644.0 | 71125.51 |
| 2026-11-07 00:00:00 | toys | 349.0 | 802.0 | 93477.93 |

## `ltv_summary`: IDENTYCZNE we wszystkich trzech silnikach
```sql
SELECT COUNT(*) AS customers, SUM(ltv) AS total_ltv, MAX(ltv) AS max_ltv, MIN(first_order_at) AS first_order FROM <katalog>.GOLD.CUSTOMER_LTV
```
Wierszy: Snowflake 1, Spark 1, DuckDB 1.

**Snowflake** (pierwsze 1 wierszy)

| CUSTOMERS | TOTAL_LTV | MAX_LTV | FIRST_ORDER |
|---|---|---|---|
| 829 | 460259.02 | 3048.74 | 2026-11-07 12:42:50.754859 |

**Spark (Horizon)** (pierwsze 1 wierszy)

| customers | total_ltv | max_ltv | first_order |
|---|---|---|---|
| 829 | 460259.02 | 3048.74 | 2026-11-07 12:42:50.754859 |

**DuckDB (Horizon)** (pierwsze 1 wierszy)

| customers | total_ltv | max_ltv | first_order |
|---|---|---|---|
| 829 | 460259.02 | 3048.74 | 2026-11-07 12:42:50.754859 |

