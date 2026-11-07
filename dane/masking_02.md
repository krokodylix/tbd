# 02_masking: Snowflake vs Spark (Horizon Scan Plan) per użytkownik (wykonano 2026-11-07 15:15:03 UTC)

To samo zapytanie co w notatniku `02_masking.py`: `SELECT <kolumny> FROM <tabela> ORDER BY 1 LIMIT 5`.

## SILVER.CUSTOMERS_CURRENT jako `PII_ADMIN_USER`: Snowflake == Spark: **TAK**

**Snowflake**

| CUSTOMER_ID | FIRST_NAME | EMAIL | PHONE | DATE_OF_BIRTH | CITY | COUNTRY |
|---|---|---|---|---|---|---|
| C000001 | Heinz-Jürgen | heinzjrgen.nerger70@web.de | +49 (0) 1157 772316 | 2005-12-19 | Lichtenfels | DE |
| C000002 | Mees | mees.roukes80@yahoo.com | +3159 6570706 | 1970-07-19 | Opijnen | NL |
| C000003 | Serpil | serpil.gorlitz62@web.de | (09971) 90697 | 1961-03-14 | Ludwigsburg | DE |
| C000004 | Cord | cord.vogt16@hotmail.de | (03536) 150991 | 2002-02-10 | Senftenberg | DE |
| C000005 | Werner | werner.gorlitz74@yahoo.de | +49(0)8450707055 | 1979-01-24 | Wurzen | DE |

**Spark (Horizon)**

| customer_id | first_name | email | phone | date_of_birth | city | country |
|---|---|---|---|---|---|---|
| C000001 | Heinz-Jürgen | heinzjrgen.nerger70@web.de | +49 (0) 1157 772316 | 2005-12-19 | Lichtenfels | DE |
| C000002 | Mees | mees.roukes80@yahoo.com | +3159 6570706 | 1970-07-19 | Opijnen | NL |
| C000003 | Serpil | serpil.gorlitz62@web.de | (09971) 90697 | 1961-03-14 | Ludwigsburg | DE |
| C000004 | Cord | cord.vogt16@hotmail.de | (03536) 150991 | 2002-02-10 | Senftenberg | DE |
| C000005 | Werner | werner.gorlitz74@yahoo.de | +49(0)8450707055 | 1979-01-24 | Wurzen | DE |

## SILVER.CUSTOMERS_CURRENT jako `SUPPORT_USER`: Snowflake == Spark: **TAK**

**Snowflake**

| CUSTOMER_ID | FIRST_NAME | EMAIL | PHONE | DATE_OF_BIRTH | CITY | COUNTRY |
|---|---|---|---|---|---|---|
| C000002 | M*** | ***@yahoo.com | ***0706 | 1970-01-01 | Opijnen | NL |
| C000008 | R*** | ***@yahoo.com | ***7744 | 2007-01-01 | Hellendoorn | NL |
| C000009 | M*** | ***@gmail.com | ***2028 | 1982-01-01 | Giethmen | NL |
| C000010 | N*** | ***@yahoo.com | ***8677 | 1989-01-01 | Kampen | NL |
| C000011 | A*** | ***@o2.pl | ***3643 | 1962-01-01 | Białogard | PL |

**Spark (Horizon)**

| customer_id | first_name | email | phone | date_of_birth | city | country |
|---|---|---|---|---|---|---|
| C000002 | M*** | ***@yahoo.com | ***0706 | 1970-01-01 | Opijnen | NL |
| C000008 | R*** | ***@yahoo.com | ***7744 | 2007-01-01 | Hellendoorn | NL |
| C000009 | M*** | ***@gmail.com | ***2028 | 1982-01-01 | Giethmen | NL |
| C000010 | N*** | ***@yahoo.com | ***8677 | 1989-01-01 | Kampen | NL |
| C000011 | A*** | ***@o2.pl | ***3643 | 1962-01-01 | Białogard | PL |

## SILVER.CUSTOMERS_CURRENT jako `ANALYST_USER`: Snowflake == Spark: **TAK**

**Snowflake**

| CUSTOMER_ID | FIRST_NAME | EMAIL | PHONE | DATE_OF_BIRTH | CITY | COUNTRY |
|---|---|---|---|---|---|---|
| C000001 | *** | *** | *** | None | Lichtenfels | DE |
| C000002 | *** | *** | *** | None | Opijnen | NL |
| C000003 | *** | *** | *** | None | Ludwigsburg | DE |
| C000004 | *** | *** | *** | None | Senftenberg | DE |
| C000005 | *** | *** | *** | None | Wurzen | DE |

**Spark (Horizon)**

| customer_id | first_name | email | phone | date_of_birth | city | country |
|---|---|---|---|---|---|---|
| C000001 | *** | *** | *** | None | Lichtenfels | DE |
| C000002 | *** | *** | *** | None | Opijnen | NL |
| C000003 | *** | *** | *** | None | Ludwigsburg | DE |
| C000004 | *** | *** | *** | None | Senftenberg | DE |
| C000005 | *** | *** | *** | None | Wurzen | DE |

**DuckDB SILVER.CUSTOMERS_CURRENT: odmowa, zgodnie z oczekiwaniem.** `Binder Error: Unable to plan scan for table CUSTOMERS_CURRENT, but table's config disabled non-server-side scan planning`

## SILVER.ORDERS_LATEST jako `PII_ADMIN_USER`: Snowflake == Spark: **TAK**

**Snowflake**

| ORDER_ID | STATUS | CARD_LAST4 | IP_ADDRESS | SHIPPING_STREET | SHIPPING_COUNTRY |
|---|---|---|---|---|---|
| O-20261107124244-14078 | cancelled | 0322 | 43.160.75.140 | Wibke-Heinz-Weg 10-20 | DE |
| O-20261107124250-63503 | delivered | nan | 63.18.181.112 | Jaydasingel 5 | NL |
| O-20261107124256-77677 | delivered | 9392 | 216.222.1.114 | Charlottehof 472 | NL |
| O-20261107124303-59007 | delivered | 3359 | 6.164.12.243 | pl. Żwirki i Wigury 97/47 | PL |
| O-20261107124309-58654 | delivered | 5617 | 193.108.170.219 | Ayten-Rudolph-Gasse 59 | DE |

**Spark (Horizon)**

| order_id | status | card_last4 | ip_address | shipping_street | shipping_country |
|---|---|---|---|---|---|
| O-20261107124244-14078 | cancelled | 0322 | 43.160.75.140 | Wibke-Heinz-Weg 10-20 | DE |
| O-20261107124250-63503 | delivered | nan | 63.18.181.112 | Jaydasingel 5 | NL |
| O-20261107124256-77677 | delivered | 9392 | 216.222.1.114 | Charlottehof 472 | NL |
| O-20261107124303-59007 | delivered | 3359 | 6.164.12.243 | pl. Żwirki i Wigury 97/47 | PL |
| O-20261107124309-58654 | delivered | 5617 | 193.108.170.219 | Ayten-Rudolph-Gasse 59 | DE |

## SILVER.ORDERS_LATEST jako `SUPPORT_USER`: Snowflake == Spark: **TAK**

**Snowflake**

| ORDER_ID | STATUS | CARD_LAST4 | IP_ADDRESS | SHIPPING_STREET | SHIPPING_COUNTRY |
|---|---|---|---|---|---|
| O-20261107124244-14078 | cancelled | 0322 | 43.160.x.x | *** | DE |
| O-20261107124250-63503 | delivered | nan | 63.18.x.x | *** | NL |
| O-20261107124256-77677 | delivered | 9392 | 216.222.x.x | *** | NL |
| O-20261107124303-59007 | delivered | 3359 | 6.164.x.x | *** | PL |
| O-20261107124309-58654 | delivered | 5617 | 193.108.x.x | *** | DE |

**Spark (Horizon)**

| order_id | status | card_last4 | ip_address | shipping_street | shipping_country |
|---|---|---|---|---|---|
| O-20261107124244-14078 | cancelled | 0322 | 43.160.x.x | *** | DE |
| O-20261107124250-63503 | delivered | nan | 63.18.x.x | *** | NL |
| O-20261107124256-77677 | delivered | 9392 | 216.222.x.x | *** | NL |
| O-20261107124303-59007 | delivered | 3359 | 6.164.x.x | *** | PL |
| O-20261107124309-58654 | delivered | 5617 | 193.108.x.x | *** | DE |

## SILVER.ORDERS_LATEST jako `ANALYST_USER`: Snowflake == Spark: **TAK**

**Snowflake**

| ORDER_ID | STATUS | CARD_LAST4 | IP_ADDRESS | SHIPPING_STREET | SHIPPING_COUNTRY |
|---|---|---|---|---|---|
| O-20261107124244-14078 | cancelled | *** | *** | *** | DE |
| O-20261107124250-63503 | delivered | *** | *** | *** | NL |
| O-20261107124256-77677 | delivered | *** | *** | *** | NL |
| O-20261107124303-59007 | delivered | *** | *** | *** | PL |
| O-20261107124309-58654 | delivered | *** | *** | *** | DE |

**Spark (Horizon)**

| order_id | status | card_last4 | ip_address | shipping_street | shipping_country |
|---|---|---|---|---|---|
| O-20261107124244-14078 | cancelled | *** | *** | *** | DE |
| O-20261107124250-63503 | delivered | *** | *** | *** | NL |
| O-20261107124256-77677 | delivered | *** | *** | *** | NL |
| O-20261107124303-59007 | delivered | *** | *** | *** | PL |
| O-20261107124309-58654 | delivered | *** | *** | *** | DE |

**DuckDB SILVER.ORDERS_LATEST: odmowa, zgodnie z oczekiwaniem.** `Binder Error: Unable to plan scan for table ORDERS_LATEST, but table's config disabled non-server-side scan planning`

