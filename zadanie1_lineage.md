# Zadanie 1: raport lineage (zespół z5)

Środowisko: GCP `tbd-2026z-studz5-data` (europe-west4), Snowflake `EHQCVVE-UY74368` (GCP_EUROPE_WEST4, Enterprise).
Pomiary z 2026-11-07, czasy w strefie Europe/Warsaw (CET). Dane zebraliśmy zapytaniami do Snowflake
(`COPY_HISTORY`, `TASK_HISTORY`, `DYNAMIC_TABLE_REFRESH_HISTORY`, `GET_LINEAGE`, `TAG_REFERENCES_ALL_COLUMNS`, `POLICY_REFERENCES`)
oraz `gcloud storage ls`.

> Uwaga o czasach: `updated_at`/`event_ts` i nazwy plików generatora są w **UTC** (typ `TIMESTAMP_NTZ`),
> a czasy Snowflake (`_INGESTED_AT`, historia pipe'ów i tasków) przeliczyliśmy na CET. Różnica wynosi +1 h.

## 1. Ścieżka batch: zmiana klienta `C001701` → `SILVER.CUSTOMERS_CURRENT` → gold

Śledzony rekord: klient `C001701` ma w plikach 3 wersje. W wersji 2 i 3 zmienia kraj z `DE` na `PL`
(Kraków).

| # | Obiekt | Co przenosi dane | Kto utworzył / plik | Czas kroku | Format | Silniki |
|---|---|---|---|---|---|---|
| 1 | proces `mise run gen:batch` | generuje zmiany 20 klientów (3–7 nowych) i zapisuje plik NDJSON | Python: `src/tbd_lakehouse/generators/batch.py`, dane `model.py` | co 180–300 s | NDJSON | – |
| 2 | bucket `gs://tbd-2026z-studz5-data-landing/customers/` | upload przez klienta GCS (`_io.GcsStorage`) | Terraform: `gcp/storage.tf` (`google_storage_bucket.landing`) | plik `customers-20261107T133809-15.json` utworzony 14:38:09 | NDJSON (nie Iceberg) | dowolny klient GCS |
| 3 | powiadomienie GCS → topic `landing-notifications` → subskrypcja `landing-notifications-snowpipe` | `OBJECT_FINALIZE` (JSON_API_V1) | Terraform: `gcp/storage.tf` (`google_storage_notification`), `gcp/pubsub.tf` | sekundy | komunikat Pub/Sub | – |
| 4 | integracje `NI_LANDING` (Pub/Sub) i `SI_LANDING` (odczyt GCS), uprawnienia IAM dla kont serwisowych Snowflake | Snowflake nasłuchuje subskrypcji i czyta bucket | Terraform: `snowflake/integrations.tf`, `snowflake/gcp_iam.tf` | – | – | – |
| 5 | stage `BRONZE.LANDING_STAGE`, format `BRONZE.NDJSON`, pipe `BRONZE.PIPE_CUSTOMERS` (`AUTO_INGEST`) | `COPY INTO BRONZE.CUSTOMERS_RAW` z metadanymi `_FILE`, `_INGESTED_AT` | **DCM**: `dcm/sources/definitions/ingest.sql` | powiadomienie odebrane 14:39:56 (**1 min 47 s** po zapisie pliku), załadowane 14:40:13 (**17 s**). Dla 22 plików klientów: od zapisu do odbioru średnio 100 s (1–258 s), od zapisu do załadowania średnio **123 s** | – | – |
| 6 | `BRONZE.CUSTOMERS_RAW` | wiersz `C001701 / DE / updated_at 13:38:09 UTC` | Terraform: `snowflake/bronze.tf` (`snowflake_iceberg_table.bronze`), tagi PII `snowflake_tag_association.pii` | – | **Iceberg** (katalog Snowflake, `EV_LAKEHOUSE` → `gs://…-lakehouse/iceberg/bronze/customers_raw…`) | Snowflake; Spark przez Horizon (zamaskowane); **DuckDB odmowa** (tabela z politykami) |
| 7 | task `OPS.RUN_DBT` na `WH_TRANSFORM` | `EXECUTE DBT PROJECT LAKEHOUSE.OPS.LAKEHOUSE_DBT ARGS='build …'` | **DCM**: `dcm/sources/definitions/dbt_task.sql`, projekt dbt wdrażany przez `mise run dbt:deploy` z `dbt/` | harmonogram **co 15 min**, przebieg trwa **23–24 s** | – | – |
| 8 | `SILVER.CUSTOMERS_SCD2` | SCD2: `valid_from`/`valid_to`/`is_current` wg `updated_at` ze źródła; deduplikacja `(customer_id, updated_at)` | **dbt**: `dbt/models/silver/customers_scd2.sql`, tagi przez post-hook `apply_pii_tags` z `_silver.yml` | w tym samym przebiegu dbt | **Iceberg** (`_dbt/SILVER/customers_scd2…`) | Snowflake; Spark (zamaskowane); DuckDB odmowa |
| 9 | `SILVER.CUSTOMERS_CURRENT` | `WHERE is_current` → `C001701 / PL / Kraków` | **dbt**: `dbt/models/silver/customers_current.sql`, post-hooki `apply_pii_tags` i `attach_row_access('country')` | w tym samym przebiegu dbt | **Iceberg** | Snowflake; Spark (maskowanie + row access przez Scan Plan); DuckDB odmowa |
| 10 | `GOLD.CUSTOMER_LTV` | `customer_key = SHA2(customer_id \|\| 'tbd-2026')`, LTV z dostarczonych zamówień | **dbt**: `dbt/models/gold/customer_ltv.sql` + makro `latest_orders()` (`dbt/macros/order_status.sql`) | w tym samym przebiegu dbt | **Iceberg** | Snowflake, Spark **i DuckDB** (brak PII) |

**Wersja 3 tego samego klienta** (powrót do PL): plik w GCS 14:55:31 → powiadomienie odebrane 14:58:56 → załadowany
14:59:49 → przebieg dbt 15:03:59–15:04:22 → `CUSTOMERS_CURRENT` pokazuje `PL`. Od zapisu pliku do silver minęło
**ok. 9 min**. Snowpipe był tu wolniejszy niż zwykle, bo w tym czasie testy (`test_session`) zatrzymywały i wznawiały pipe'y.

**Ważna obserwacja:** zmiana z pliku klientów **nie dociera do `GOLD.CUSTOMER_LTV`**.
`GET_LINEAGE('LAKEHOUSE.GOLD.CUSTOMER_LTV', …)` zwraca jedno źródło, `BRONZE.ORDERS_EVENTS` (ścieżka streamingowa).
`country` w tej tabeli to `shipping_country` z zamówień, a z danymi klienta łączy ją tylko `customer_key`, czyli skrót
`customer_id`. `C001701` ma tam klucz `e5ece20b…b649`, 1 zamówienie i LTV 829,14. Jedyna tabela gold zbudowana
w całości z plików batch to `GOLD.RETURN_RATES` (`RETURNS_RAW` → `RETURNS` i `PRODUCTS_RAW` → `PRODUCTS` → `RETURN_RATES`).

```mermaid
flowchart LR
  subgraph Laptop
    G["gen:batch<br/>generators/batch.py"]
  end
  subgraph GCP["GCP tbd-2026z-studz5-data"]
    B[("GCS landing<br/>customers/*.json")]
    T{{"Pub/Sub<br/>landing-notifications"}}
  end
  subgraph SF["Snowflake LAKEHOUSE (Iceberg w gs://…-lakehouse)"]
    P["PIPE_CUSTOMERS<br/>(DCM, auto-ingest)"]
    BR[("BRONZE.CUSTOMERS_RAW<br/>Terraform")]
    K["task RUN_DBT co 15 min<br/>(DCM) → dbt build"]
    S2[("SILVER.CUSTOMERS_SCD2<br/>dbt")]
    SC[("SILVER.CUSTOMERS_CURRENT<br/>dbt + RAP")]
    OE[("BRONZE.ORDERS_EVENTS<br/>ścieżka streaming")]
    LTV[("GOLD.CUSTOMER_LTV<br/>dbt, bez PII")]
    RR[("GOLD.RETURN_RATES<br/>dbt")]
    RRAW[("BRONZE.RETURNS_RAW / PRODUCTS_RAW")]
  end
  G -->|upload NDJSON| B -->|OBJECT_FINALIZE| T -->|NI_LANDING| P -->|COPY INTO| BR
  BR --> K --> S2 --> SC
  OE -->|latest_orders| LTV
  SC -. "tylko klucz sha2(customer_id)" .- LTV
  B -->|returns/, products/| RRAW --> RR
```

**Lineage w Snowsight** (Catalog → `SILVER.CUSTOMERS_CURRENT` → Lineage): BRONZE.CUSTOMERS_RAW → SILVER.CUSTOMERS_SCD2 → SILVER.CUSTOMERS_CURRENT.
Snowflake widzi tylko własne obiekty, dlatego kroki 1–4 (generator, GCS, Pub/Sub) dodaliśmy do diagramu powyżej na podstawie kodu.

![Lineage CUSTOMERS_CURRENT w Snowsight](zrzuty/02_lineage_customers_current.png)

**Krok 2, poza Snowflake:** pliki NDJSON z generatora w buckecie landing. Pierwszy zrzut to pełna pula 2000 klientów (626,8 KB),
kolejne to zmiany ok. 6 KB co 3–5 min.

![Pliki customers w buckecie landing](zrzuty/11_gcs_landing_customers.png)

**Krok 7:** historia taska `RUN_DBT`: harmonogram `15 MINUTE`, wszystkie przebiegi `Succeeded`, 21–24 s, właściciel `PIPELINE_ADMIN`,
warehouse `WH_TRANSFORM`.

![Historia taska RUN_DBT](zrzuty/09_task_run_dbt.png)

## 2. Ścieżka streaming: zamówienie `O-20261107140216-59345` → `GOLD.ORDERS_BY_COUNTRY_STATUS_RT`

Zamówienie (NL, 208,82 EUR) przeszło przez cykl `placed → paid → shipped → delivered`. Śledzimy zdarzenie `delivered`.

| # | Obiekt | Co przenosi dane | Kto utworzył / plik | Czas kroku | Format | Silniki |
|---|---|---|---|---|---|---|
| 1 | proces `mise run gen:stream` | cykl życia zamówienia (zdarzenia o rosnącym `event_ts`) i kliknięcia, 2 zdarzenia/s | Python: `src/tbd_lakehouse/generators/stream.py`, `model.py` | `delivered` z `event_ts` 14:07:00.98 UTC = 15:07:00.98 CET | JSON | – |
| 2 | topic `orders-events` | `publisher.publish` | Terraform: `gcp/pubsub.tf` | publikacja 15:07:01.16 (**0,2 s**, to `_INGESTED_AT` = `publish_time`) | komunikat Pub/Sub (retencja 7 dni) | – |
| 3 | subskrypcja `orders-events-bridge` → proces `mise run bridge` | pull (do 500 komunikatów, pętla co 0,5 s), mapowanie na wiersz, `append_rows` do kanału `bridge-orders_events`; **ack dopiero po commicie** w Snowflake | Terraform: `gcp/pubsub.tf`; Python: `src/tbd_lakehouse/bridge/main.py`, `mapping.py`; użytkownik `INGEST_SVC` (klucz RSA): `snowflake/users.tf` | sekundy | – | – |
| 4 | pipe `BRONZE.PIPE_ORDERS_STREAM` (Snowpipe Streaming, high-performance) | `COPY INTO BRONZE.ORDERS_EVENTS FROM TABLE(DATA_SOURCE(TYPE => 'STREAMING'))` | **DCM**: `dcm/sources/definitions/streaming_pipes.sql` | sekundy | – | – |
| 5 | `BRONZE.ORDERS_EVENTS` | 4 wiersze zamówienia (po jednym na zdarzenie) | Terraform: `snowflake/bronze.tf`, tagi `CARD`/`IP`/`ADDRESS` | – | **Iceberg** | Snowflake; Spark (zamaskowane); DuckDB odmowa |
| 6 | `SILVER.ORDERS_LATEST` (dynamic Iceberg table, właściciel `PIPELINE_ADMIN`, `WH_TRANSFORM`) | deduplikacja po `event_id`, potem ostatni status wg `event_ts` | Terraform: `snowflake/dynamic_tables.tf` (`snowflake_execute.dynamic_table`, provider `snowflake.pipeline`) | `TARGET_LAG = 5 minutes`, odświeżenie `FULL`. Odświeżenie z `data_timestamp` 15:08:42 (15:08:46–15:08:49) pokazało `delivered`: **1 min 48 s** po publikacji. W zapytaniu wykonanym przed tym odświeżeniem silver pokazywał jeszcze `shipped` | **Iceberg** (dynamic) | Snowflake; Spark (zamaskowane); DuckDB odmowa |
| 7 | `GOLD.ORDERS_BY_COUNTRY_STATUS_RT` (dynamic Iceberg table) | `GROUP BY shipping_country, status` → wiersz `NL / delivered` (193 zamówienia, 77 150,84) | Terraform: `snowflake/dynamic_tables.tf` (`snowflake_execute.dynamic_table_gold`) | odświeżenie 15:08:49–15:08:50, czyli **ok. 1 min 49 s od publikacji** | **Iceberg** (dynamic) | Snowflake, Spark **i DuckDB** (brak PII) |

Statystyki dynamic tables z 2 h: `ORDERS_LATEST` miał 30 odświeżeń trwających średnio 2 s,
a `ORDERS_BY_COUNTRY_STATUS_RT` 26 odświeżeń trwających średnio 1 s. Scheduler odświeża częściej niż raz na 5 min, żeby
nie przekroczyć docelowego opóźnienia dla całego łańcucha silver → gold.

Te same zdarzenia czyta też dbt (`GOLD.CUSTOMER_LTV`, `DAILY_SALES_BY_CATEGORY`, `RETURN_RATES` przez makro
`latest_orders()`), ale w trybie batch, co 15 minut.
Przykład: klient tego zamówienia (`C000595`) pojawił się w `GOLD.CUSTOMER_LTV` (klucz `8d3a47dc…604a`, NL, 1 zamówienie,
LTV 208,82) dopiero po przebiegu dbt 15:20:33–15:20:57, czyli **ok. 14 min** po zdarzeniu `delivered`. Dynamic table potrzebowała na to samo 1 min 49 s.

```mermaid
flowchart LR
  subgraph Laptop
    GS["gen:stream<br/>generators/stream.py"]
    BRG["bridge<br/>bridge/main.py<br/>(ack po commicie)"]
  end
  subgraph GCP["GCP tbd-2026z-studz5-data"]
    TO{{"Pub/Sub topic<br/>orders-events"}}
    SU["subskrypcja<br/>orders-events-bridge"]
  end
  subgraph SF["Snowflake LAKEHOUSE (Iceberg w gs://…-lakehouse)"]
    PS["PIPE_ORDERS_STREAM<br/>Snowpipe Streaming (DCM)"]
    OE[("BRONZE.ORDERS_EVENTS<br/>Terraform")]
    OL[("SILVER.ORDERS_LATEST<br/>dynamic, lag 5 min")]
    RT[("GOLD.ORDERS_BY_COUNTRY_STATUS_RT<br/>dynamic, lag 5 min, bez PII")]
    DBT[("GOLD.CUSTOMER_LTV …<br/>dbt co 15 min")]
  end
  GS -->|publish JSON| TO --> SU -->|pull| BRG -->|append_rows, INGEST_SVC| PS --> OE
  OE -->|dedup event_id + ostatni status| OL -->|GROUP BY kraj, status| RT
  OE -.->|latest_orders| DBT
```

**Lineage w Snowsight** (Catalog → `GOLD.ORDERS_BY_COUNTRY_STATUS_RT` → Lineage): BRONZE.ORDERS_EVENTS → SILVER.ORDERS_LATEST →
GOLD.ORDERS_BY_COUNTRY_STATUS_RT. Kroki 1–3 (generator, Pub/Sub, bridge) są poza Snowflake i pochodzą z kodu.

![Lineage ORDERS_BY_COUNTRY_STATUS_RT w Snowsight](zrzuty/01_lineage_orders_rt.png)

**Krok 3, poza Snowflake:** subskrypcja `orders-events-bridge`. Wiek najstarszej niepotwierdzonej wiadomości to zwykle
ok. 0,1 min (bridge nadąża). Piki ok. 14:40 i 16:00 to przerwy (`mise run stop`, restart maszyny), po których bridge
odebrał zaległe wiadomości. Pub/Sub przechowuje je 7 dni, więc nic nie zginęło.

![Metryki subskrypcji orders-events-bridge](zrzuty/13a_pubsub_orders_events_bridge.png)

**Krok 6:** historia odświeżeń `SILVER.ORDERS_LATEST`: **100% czasu w docelowym opóźnieniu**, target lag 5 min, faktyczne opóźnienie
ok. 3 min 15 s, odświeżenie co ok. 3 min 12 s, każde 1,3–3,2 s, tryb `Full`, `WH_TRANSFORM`. Snowflake podpowiada, że tryb
`AUTO` wybrał `FULL`, bo zapytanie z podwójnym `QUALIFY ROW_NUMBER()` jest za złożone na odświeżanie przyrostowe.

![Historia odświeżeń ORDERS_LATEST](zrzuty/08b_dt_orders_latest_refresh_history.png)

![Szczegóły ORDERS_BY_COUNTRY_STATUS_RT](zrzuty/08_dt_orders_rt_overview.png)

**Format Iceberg w naszym buckecie:** `BRONZE.ORDERS_EVENTS` to katalog `iceberg/bronze/orders_events.<sufiks>/` z podkatalogami
`data/` (pliki Parquet zapisywane co kilka sekund przez Snowpipe Streaming) i `metadata/` (metadane Iceberg).

![Pliki Parquet tabeli ORDERS_EVENTS](zrzuty/12b_gcs_iceberg_orders_events_data.png)

## 3. Kolumny PII: `email` (batch) i `ip_address` (streaming)

Tag: `LAKEHOUSE.GOVERNANCE.PII_TYPE` (`snowflake/governance.tf`), `PROPAGATE = ON_DEPENDENCY_AND_DATA_MOVEMENT`.
Do tagu są przypięte dwie polityki maskowania: `MP_PII_STRING` (VARCHAR) i `MP_PII_DATE` (DATE).

| Kolumna | Tabela | `PII_TYPE` | `apply_method` | Kto nadał tag |
|---|---|---|---|---|
| `EMAIL` | `BRONZE.CUSTOMERS_RAW` | `EMAIL` | `MANUAL` | Terraform `snowflake_tag_association.pii` (`bronze.tf`) |
| `EMAIL` | `SILVER.CUSTOMERS_SCD2` | `EMAIL` | `MANUAL` | dbt: `meta: {pii_type: EMAIL}` w `_silver.yml` → post-hook `apply_pii_tags` |
| `EMAIL` | `SILVER.CUSTOMERS_CURRENT` | `EMAIL` | `MANUAL` | jak wyżej |
| – | `GOLD.CUSTOMER_LTV` | brak | – | brak kolumn PII (`customer_key` to skrót SHA-256) |
| `IP_ADDRESS` | `BRONZE.ORDERS_EVENTS` | `IP` | `MANUAL` | Terraform (`bronze.tf`) |
| `IP_ADDRESS` | `SILVER.ORDERS_LATEST` | `IP` | **`PROPAGATED`** | propagacja tagu wzdłuż lineage (dynamic table) |
| `IP_ADDRESS` | `SILVER.CLICKSTREAM` | `IP` | **`PROPAGATED`** | jak wyżej (z `BRONZE.CLICKSTREAM_EVENTS`) |
| – | `GOLD.ORDERS_BY_COUNTRY_STATUS_RT` | brak | – | agregat bez kolumny `ip_address` |

W silver dbt tworzy tabele od nowa przy każdym przebiegu, więc tag w batchu jest ustawiany jawnie (`MANUAL`) przez post-hook.
W streamingu tag na kolumnach dynamic tables pojawia się sam, z lineage (`PROPAGATED`).

**Gdzie działa maskowanie:** `POLICY_REFERENCES` pokazuje `MP_PII_STRING` na `EMAIL` (i pozostałych kolumnach z tagiem)
w `CUSTOMERS_CURRENT` oraz na `IP_ADDRESS` w `ORDERS_LATEST`, w obu przypadkach przez `TAG_NAME = PII_TYPE`.
Polityka wykonuje się **przy odczycie** (w Snowflake w każdym zapytaniu, a dla Sparka w Horizon Scan Plan) według
`CURRENT_ROLE()`. `PIPELINE_ADMIN` (właściciel dynamic tables i modeli dbt) jest zwolniony z maskowania,
więc tabele pochodne przechowują surowe wartości. Na `CUSTOMERS_CURRENT` działa też row access policy `RAP_SUPPORT_COUNTRY`.
Pliki Parquet w buckecie **nie są** maskowane, więc ochronę na tym poziomie zapewnia tylko IAM bucketu.
W buckecie jest też katalog `iceberg/LAKEHOUSE/`, w którym Horizon Scan Plan zapisuje dla Sparka przefiltrowane i zamaskowane
zbiory danych (przechowywane do 24 h). Obok katalogów warstw widać też `_dbt/` (tabele z dbt).

![Katalogi w iceberg/](zrzuty/12a_gcs_lakehouse_iceberg.png)

**`ip_address` (streaming), `SILVER.ORDERS_LATEST`:** tagi `PII_TYPE` (`IP`, `CARD`, `ADDRESS`) i polityka `MP_PII_STRING` są
na kolumnach, chociaż nikt ich na tej tabeli nie ustawiał: przyszły przez propagację z `BRONZE.ORDERS_EVENTS`.
`SHIPPING_COUNTRY` nie ma tagu, bo jest kluczem row access.

![Tagi w ORDERS_LATEST (nagłówek)](zrzuty/03b_tagi_orders_latest_naglowek.png)

![Tagi w ORDERS_LATEST (wszystkie kolumny PII)](zrzuty/03_tagi_orders_latest.png)

**`email` (batch), `SILVER.CUSTOMERS_CURRENT`:** tagi nadane przez dbt na 7 kolumnach PII (`EMAIL`, `NAME` ×2, `PHONE`, `DOB`,
`ADDRESS` ×2). `COUNTRY` i `CITY` są bez tagu.

![Tagi w CUSTOMERS_CURRENT](zrzuty/04_tagi_customers_current.png)

## 4. Porównanie ścieżek

| | Batch (pliki → Snowpipe → dbt) | Streaming (Pub/Sub → Snowpipe Streaming → dynamic tables) |
|---|---|---|
| **Opóźnienie (zmierzone)** | Snowpipe: średnio 123 s od zapisu pliku do bronze (maks. ok. 4,5 min). dbt: czekanie na task, 0–15 min. Od pliku do silver **ok. 9 min** w naszym pomiarze, a w najgorszym razie ok. 17 min | od publikacji do gold **ok. 1 min 49 s**. Górna granica to docelowe opóźnienie 5 min na tabelę w łańcuchu |
| **Koszt** | Snowpipe (auto-ingest) ok. 0 kredytów (`COPY_FILES` 0,001, `PIPE` 0,000). Task dbt to 23 s pracy `WH_TRANSFORM` co 15 min, a każde wybudzenie warehouse'u to minimum 60 s rozliczenia | Snowpipe Streaming ok. 0 kredytów (`SNOWPIPE_STREAMING` 0,000). Dynamic tables budzą `WH_TRANSFORM` co kilka minut: przy lagu 5 min warehouse pracuje prawie bez przerwy (`WH_TRANSFORM` ok. 0,42 kredytu/h razem z dbt; na rys. 6 widać odświeżenie co ok. 3 min, czyli ok. 450 wybudzeń na dobę, a lag 1 min to ok. 24 kredyty/dobę). Bridge działa na laptopie |
| **Całość** | w czasie całego labu (ok. 3,5 h przepływu danych) zużyliśmy **2,77 kredytu z 12 (23%, ok. $10,80)**: `WH_TRANSFORM` (dynamic tables + dbt) **1,55**, `WH_QUERY` (testy, lab, zapytania) 1,04, `COMPUTE_WH` (Snowsight podczas robienia zrzutów) 0,44, serverless 0,04 (`EXTERNAL_GOVERNANCE`, czyli Horizon Scan Plan, 0,030; Snowpipe i Snowpipe Streaming ok. 0) | |
| **Gdzie są usuwane duplikaty** | `SILVER.CUSTOMERS_SCD2`: `QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id, updated_at ORDER BY _ingested_at DESC) = 1`, czyli ponownie wysłany plik nie tworzy nowej wersji. Snowpipe sam pomija pliki już załadowane (metadane ładowania). `PRODUCTS` i `RETURNS` deduplikują po kluczu | Bronze przyjmuje duplikaty (at-least-once: bridge potwierdza po commicie, więc po awarii albo `stop`/`start` komunikaty wracają). Zmierzyliśmy **28 duplikatów `event_id`** w `BRONZE.CLICKSTREAM_EVENTS` (8641 wierszy) i 0 w `ORDERS_EVENTS`. Usuwa je dopiero silver: `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at) = 1` w `ORDERS_LATEST` i `CLICKSTREAM`, a ostatni status wybiera `event_ts`, nie kolejność przybycia |
| **Kolejność zdarzeń** | `updated_at` ze źródła (test jednostkowy dbt `unit_test_customers_scd2_out_of_order`) | `event_ts` ze źródła; przy remisie decyduje ranking statusu |
| **Odczyt poza Snowflake** | tabele silver: Spark tylko przez Horizon (z maskowaniem); gold: także DuckDB | tak samo |

Koszty w Snowsight (Cost Management → Consumption, warehouse'y) w trakcie labu (liczby końcowe w tabeli powyżej):

![Koszty Snowflake](zrzuty/10_koszty_snowflake.png)
