# Sprawozdanie: TBD Lakehouse (GCP + Snowflake), zespół z5

Laboratorium z przedmiotu *Techniki i technologie Big Data*, repozytorium `tbd-lakehouse-stud`.
Zakres: kroki 1–11 z README (punkt 11, emulator floci: [zadanie3_floci.md](zadanie3_floci.md)).

| | |
|---|---|
| Semestr / zespół | `2026z` / `z5` |
| Projekty GCP | `tbd-2026z-studz5-mgmt` (stan Terraform, budżet), `tbd-2026z-studz5-data` (dane) |
| Region | GCP `europe-west4`, Snowflake `GCP_EUROPE_WEST4` |
| Konto Snowflake | `EHQCVVE-UY74368`, Enterprise, trial |
| Data | 2026-11-07 |

## Spis treści

1. [Architektura](#1-architektura)
2. [Przebieg: poświadczenia i narzędzia](#2-przebieg-poświadczenia-i-narzędzia)
3. [Przebieg: budowa infrastruktury](#3-przebieg-budowa-infrastruktury-mise-run-up)
4. [Uruchomienie przepływu danych](#4-uruchomienie-przepływu-danych)
5. [Testy](#5-testy-mise-run-test)
6. [Zadanie 1: lineage](zadanie1_lineage.md)
7. [Zadanie 2: rola MARKETING i maskowanie](zadanie2_masking.md)
8. [Koszty](#8-koszty)
9. [Problemy i ich rozwiązania](#9-problemy-i-ich-rozwiązania)
10. [Kryteria sukcesu](#10-kryteria-sukcesu)
11. [Zrzuty ekranu](#11-zrzuty-ekranu)
12. [Zniszczenie środowiska](#12-zniszczenie-środowiska-krok-10)
13. [Punkt 11: emulator floci](zadanie3_floci.md)

Zawartość katalogu:

| Ścieżka | Co zawiera |
|---|---|
| `README.md` | to sprawozdanie |
| `zadanie1_lineage.md` | raport lineage (zadanie 1) |
| `zadanie2_masking.md` | rola MARKETING i maskowanie (zadanie 2) |
| `zadanie3_floci.md` | lokalny emulator chmury floci (punkt 11) |
| `floci/` | `compose.yml`, `main.tf` (bucket S3), `env.sh` do punktu 11 |
| `zadanie2/` | diff zmian w Terraform, kopia notatnika `03_masking_z5.py`, wynik wykonania notatnika |
| `notatnik/03_masking_z5.html` | notatnik wyeksportowany do HTML (headless `marimo export html`) |
| `dane/` | zapytania SQL do lineage, tagów i kosztów oraz ich wyniki |
| `zrzuty/` | zrzuty ekranu z Snowsight, labu (marimo) i GCP Console (spis w sekcji 11) |
| `logi/` | logi każdego kroku (`mise run …`, Terraform, testy, generatory, bridge) |
| `pdf/` | PDF-y do oddania: `z5-lineage.pdf`, `z5-masking.pdf`, `z5-floci.pdf` |
| `.build/` | generowanie PDF-ów: `topdf.sh [all\|lineage\|floci]` → `md2pdf.py` (Markdown → HTML z marked + mermaid → headless Firefox, A4 poziomo). HTML pośredni w `.build/html/` |
| `poswiadczenia.md` | checklista poświadczeń. **Zawiera ID konta rozliczeniowego, nie publikować.** |

## 1. Architektura

```mermaid
flowchart LR
  subgraph L["Laptop (mise run …)"]
    GB["gen:batch"]
    GS["gen:stream"]
    BR["bridge"]
    LAB["lab: marimo<br/>Spark + DuckDB (Docker)"]
  end
  subgraph G["GCP europe-west4"]
    LAND[("GCS landing")]
    PS{{"Pub/Sub<br/>orders / clickstream / landing-notifications"}}
    LH[("GCS lakehouse<br/>pliki Iceberg (Parquet)")]
  end
  subgraph S["Snowflake GCP_EUROPE_WEST4"]
    PIPE["Snowpipe auto-ingest"]
    PSS["Snowpipe Streaming"]
    BRZ[("BRONZE")]
    DBT["dbt (task co 15 min)"]
    DT["dynamic tables (lag 5 min)"]
    SG[("SILVER / GOLD")]
    HZ["Horizon<br/>Iceberg REST + Scan Plan"]
    GOV["GOVERNANCE<br/>tag PII_TYPE, maskowanie, RAP"]
  end
  GB --> LAND --> PS --> PIPE --> BRZ
  GS --> PS --> BR --> PSS --> BRZ
  BRZ --> DBT --> SG
  BRZ --> DT --> SG
  BRZ -. dane .-> LH
  SG -. dane .-> LH
  LAB --> HZ --> SG
  GOV -. polityki .- SG
```

Każda warstwa (bronze, silver, gold) to **tabele Iceberg zarządzane przez Snowflake**, zapisane w buckecie
`gs://tbd-2026z-studz5-data-lakehouse/iceberg/` (external volume `EV_LAKEHOUSE`). Spark i DuckDB czytają te same
pliki przez Horizon (Iceberg REST). Przy tabelach z PII Spark dostaje od Horizon dane już zamaskowane (Scan Plan API),
a DuckDB, który nie obsługuje planowania skanu po stronie serwera, dostaje odmowę.

Kto tworzy co:

| Narzędzie | Obiekty | Pliki |
|---|---|---|
| Terraform `bootstrap` | projekt mgmt, bucket stanu, budżet GCP $50 | `bootstrap/*.tf` |
| Terraform `gcp` | projekt data, buckety landing i lakehouse, topiki i subskrypcje Pub/Sub, powiadomienia GCS | `gcp/*.tf` |
| Terraform `snowflake` | baza, schematy, role, użytkownicy, warehouse `WH_TRANSFORM`, integracje, external volume, tabele bronze, dynamic tables, tag, polityki, resource monitor, budżet | `snowflake/*.tf`, `snowflake/sql/*.sql` |
| DCM | stage, format pliku, pipe'y (auto-ingest i streaming), task `RUN_DBT` | `dcm/sources/definitions/*.sql` |
| dbt | modele silver/gold (batch), tagi PII z `meta`, podpięcie row access policy | `dbt/models`, `dbt/macros` |
| Python | generatory, bridge, operacje (`stop`/`start`/`cost`), helpery labu | `src/tbd_lakehouse/` |

## 2. Przebieg: poświadczenia i narzędzia

| Poświadczenie / zasób | Jak uzyskane |
|---|---|
| Konto rozliczeniowe GCP | kupon edukacyjny, „Konto rozliczeniowe na potrzeby edukacyjne” (bez karty płatniczej) |
| gcloud + ADC | `gcloud auth login` i `gcloud auth application-default login` na prywatnym koncie Google |
| Trial Snowflake | Enterprise, Google Cloud, Europe West 4 |
| Klucz `TERRAFORM_SVC` | `mise run sf:keygen` → `.secrets/terraform_svc.p8`. SQL bootstrapu (warehouse `WH_QUERY`, użytkownik `TERRAFORM_SVC` z kluczem RSA, `ACCOUNTADMIN`) wykonaliśmy przez `snow sql` jako użytkownik `ADMIN`, któremu wcześniej dodaliśmy osobny klucz RSA (`.secrets/admin.p8`) zamiast hasła |
| Klucz `INGEST_SVC`, PAT użytkowników demo, token labu | tworzone automatycznie (Terraform, `mise run lab`) w `.secrets/` |

Narzędzia: `mise` (instalacja do `~/.local/bin`), a przez nie terraform 1.14, gcloud, snow CLI 3.31, uv/python 3.12, dbt 1.9 i duckdb.
Do tego Docker z `docker compose` i użytkownik w grupie `docker`.

## 3. Przebieg: budowa infrastruktury (`mise run up`)

Kroki uruchamialiśmy pojedynczo, z `TBD_AUTO_APPROVE=1`, a plany Terraform są zapisane w logach.

| Krok | Wynik | Czas | Log |
|---|---|---|---|
| `mise run bootstrap` | 12 zasobów (projekt mgmt, 8 API, bucket stanu, kanał e-mail, budżet) | 3 min 53 s | `logi/01_bootstrap.log` |
| `mise run gcp` | 17 zasobów (projekt data, 2 buckety, 3 topiki, 3 subskrypcje, powiadomienie GCS) | 4 min 23 s | `logi/02_gcp.log` |
| `mise run snowflake` | 8 zasobów (pierwszy przebieg: `PIPELINE_ADMIN` + `WH_TRANSFORM`), potem 169 zasobów | – | `logi/03_snowflake.log` |
| `mise run dbt:deploy` | projekt dbt `LAKEHOUSE.OPS.LAKEHOUSE_DBT` (16 plików) | 32 s | `logi/04_dbt_deploy.log` |
| `mise run dcm` | 10 encji DCM (stage, format, 5 pipe'ów, task `RUN_DBT`) + odświeżenie pipe'ów | 72 s | `logi/05_dcm.log` |

## 4. Uruchomienie przepływu danych

W tle (logi `logi/10_*.log` – `13_*.log`): `mise run gen:batch`, `mise run gen:stream`, `mise run bridge`, `mise run lab`.
Lab (marimo) działał pod `http://localhost:2718`.

Stan po ok. 20 min przepływu:

| Tabela | Wierszy |
|---|---|
| `BRONZE.CUSTOMERS_RAW` | 2300 → 2420 |
| `BRONZE.PRODUCTS_RAW` | 275 |
| `BRONZE.RETURNS_RAW` | 140 |
| `BRONZE.ORDERS_EVENTS` | 2091 → 2839 |
| `BRONZE.CLICKSTREAM_EVENTS` | 6247 → 8641 |
| `SILVER.ORDERS_LATEST` | 534 |
| `SILVER.CUSTOMERS_CURRENT` | 2061 (pod koniec labu 2225) |
| `GOLD.CUSTOMER_LTV` | 324 |
| `GOLD.ORDERS_BY_COUNTRY_STATUS_RT` | 15 |

## 5. Testy (`mise run test`)

Wynik po wdrożeniu zadania 2 (rola MARKETING), czyli z naszymi zmianami (`logi/30_test.log`):

```
== host checks (Terraform, GCP, Snowflake, pipelines) ==
31 passed in 453.48s (0:07:33)
== lab checks (Spark + DuckDB via Horizon) ==
11 passed in 103.40s (0:01:43)

Exercise checks
==============================================================================
1 Infra              PASS     4 test(s)
2 Batch path         PASS     5 test(s)
3 Streaming path     PASS     4 test(s)
4 Parity             PASS     3 test(s)
5 Masking            PASS     14 test(s)
6 Tag propagation    PASS     5 test(s)
7 Guardrails         PASS     7 test(s)
==============================================================================
```

**7 × PASS** (42 testy).

**Zgodność silników (test 4) w notatniku `01_parity`:** te same zapytania do gold w Snowflake, Sparku i DuckDB dają identyczne
wyniki dla wszystkich trzech zapytań (`rt_by_country_status` 15 wierszy, `daily_sales` 8, `ltv_summary` 1). Pełne tabele
z każdego silnika są w `dane/parity_01.md`. Na zrzucie widać komunikat „Identical in all three engines”. marimo ściska trzy tabele
w wąskim oknie, więc częściowo na siebie nachodzą, i dlatego liczby podajemy w pliku.

![01_parity: Snowflake, Spark, DuckDB](zrzuty/05_parity.png)

## 6. Zadanie 1: lineage

Raport: **[zadanie1_lineage.md](zadanie1_lineage.md)**. Najważniejsze wyniki:

- **batch:** zmiana klienta `C001701` (DE → PL) przeszła z pliku w GCS do `SILVER.CUSTOMERS_CURRENT` w ok. 9 min
  (Snowpipe średnio 123 s, potem czekanie na task dbt co 15 min, przebieg 23 s).
- **streaming:** zdarzenie `delivered` zamówienia `O-20261107140216-59345` przeszło z Pub/Sub do
  `GOLD.ORDERS_BY_COUNTRY_STATUS_RT` w ok. **1 min 49 s**.
- **tagi:** `email` ma tag `MANUAL` (Terraform w bronze, post-hook dbt w silver), a `ip_address` ma `MANUAL` w bronze i
  **`PROPAGATED`** w dynamic tables.
- **duplikaty:** w bronze jest 28 duplikatów `event_id` w clickstreamie (at-least-once), usuwanych w silver.
- **`GOLD.CUSTOMER_LTV`** nie zależy od plików klientów: buduje się z `BRONZE.ORDERS_EVENTS`
  (potwierdza to `GET_LINEAGE`).

## 7. Zadanie 2: rola MARKETING

Opis: **[zadanie2_masking.md](zadanie2_masking.md)**, notatnik `lab/notebooks/03_masking_z5.py`.
Siedem funkcji maskujących (co drugi znak, pseudonim e-maila z domeną, cyfry → `#`, pierwszy i ostatni znak, dekada urodzenia,
sieć /16, pełne ukrycie karty). Kontrola w Snowflake i w Sparku: **22/22 PASS**. MARKETING widzi wszystkie wiersze
(2225 przy ostatnim uruchomieniu), SUPPORT tylko PL i NL (1512), DuckDB dalej dostaje odmowę, a `mise run test` daje 7 × PASS.

## 8. Koszty

Stan końcowy, przed zatrzymaniem środowiska (`dane/koszty_koncowe.txt`, `mise run cost` + `WAREHOUSE_METERING_HISTORY`):
**2,77 z 12 kredytów (23%, ok. $10,80)**.

| Pozycja | Kredyty | Co to jest |
|---|---|---|
| `WH_TRANSFORM` | 1,55 | dynamic tables (odświeżenie co ok. 3 min) + task dbt (co 15 min), ok. 0,42 kredytu/h |
| `WH_QUERY` | 1,04 | `mise run test` (ok. 9 min), lab (Spark/DuckDB przez Horizon), nasze zapytania SQL |
| `COMPUTE_WH` | 0,44 | domyślny warehouse Snowsight, czyli przeglądanie interfejsu przy robieniu zrzutów (nie pipeline) |
| serverless | 0,04 | `EXTERNAL_GOVERNANCE` (Horizon Scan Plan) 0,030, optymalizacja tabel 0,004; Snowpipe i Snowpipe Streaming ok. 0 |

Wcześniejszy odczyt (`dane/koszty.txt`, ok. 15:10) pokazywał 0,87 kredytu. `ACCOUNT_USAGE` ma do 3 h opóźnienia, a środowisko
działało jeszcze ok. 1,5 h. Po każdej sesji uruchamialiśmy `mise run stop`. W GCP wydaliśmy $0,00 (budżet $50, alerty 50/75/90/100%).

![Koszty w Snowsight](zrzuty/10_koszty_snowflake.png)

![Budżet GCP](zrzuty/14_gcp_budzet.png)

## 9. Problemy i ich rozwiązania

| Problem | Przyczyna | Rozwiązanie |
|---|---|---|
| `sh: 1: set: Illegal option -o pipefail` przy `mise run bootstrap` | mise uruchamia zadania przez `sh` (na Ubuntu to `dash`), który nie zna `pipefail` | `mise settings set unix_default_inline_shell_args "bash -c"` |
| obraz labu się nie buduje: `exit code: 132` przy `import duckdb` | maszyna wirtualna (VirtualBox) nie udostępniała instrukcji **AVX/AVX2**, a DuckDB 2.0 ich wymaga (SIGILL). Na hoście Windows Hyper-V ukrywał AVX przed VirtualBoxem | wyłączenie Hyper-V/VBS na hoście, restart. Przed restartem `mise run stop`, po nim `mise run start` |
| Docker bez `docker compose`, `permission denied` na sockecie | zainstalowany pakiet `docker.io` z Ubuntu bez pluginu compose; nowa grupa `docker` nie działa w trwającej sesji | `apt install docker-compose-v2`, `usermod -aG docker`, ponowne zalogowanie |
| nowa rola nie widzi istniejących tabel silver/gold | *future grants* obejmują tylko obiekty utworzone później | jawny `GRANT SELECT ON ALL … IN SCHEMA` (`marketing_existing_select`) |
| `CARD` dla płatności bez karty pokazywał `****` zamiast NULL | stała w polityce zastępowała też NULL | `IFF(val IS NULL, NULL, '****')` |

## 10. Kryteria sukcesu

- [x] Wszystkie root-y Terraform wdrożone na czystym koncie rozliczeniowym i świeżym trialu (`mise run up`, krokami).
- [x] Ścieżka batch i ścieżka streaming dostarczają dane do gold.
- [x] Gold czytany ze Sparka **i** DuckDB w marimo, wyniki takie same jak w Snowflake (test 4 PASS, `dane/parity_01.md`, zrzut 05).
- [x] Maskowanie per rola sprawdzone w Snowflake i w Sparku przez Horizon (testy 5 i 6 PASS, notatnik zadania 2).
- [x] `mise run test`: 7 × PASS.
- [x] PDF-y gotowe: `pdf/z5-lineage.pdf` (ok. 4 strony A4 poziomo + załącznik ze zrzutami) i `pdf/z5-masking.pdf` (wykonany notatnik `03_masking_z5`). **Do wgrania na platformę kursu.**
- [x] Zniszczenie (`mise run destroy`) i `mise run verify-destroyed` → *All clean* (sekcja 12).
- [ ] floci (punkt 11): [zadanie3_floci.md](zadanie3_floci.md), do wgrania jako `pdf/z5-floci.pdf`.

## 11. Zrzuty ekranu

Zrzuty są w katalogu `zrzuty/` i wstawione w odpowiednie miejsca raportów. Zrobione 2026-11-07, przed zniszczeniem środowiska.

| Plik | Co pokazuje | Gdzie użyty |
|---|---|---|
| `01_lineage_orders_rt.png` | lineage w Snowsight: ORDERS_EVENTS → ORDERS_LATEST → ORDERS_BY_COUNTRY_STATUS_RT | zadanie 1, ścieżka streaming |
| `02_lineage_customers_current.png` | lineage w Snowsight: CUSTOMERS_RAW → CUSTOMERS_SCD2 → CUSTOMERS_CURRENT | zadanie 1, ścieżka batch |
| `03_tagi_orders_latest.png`, `03b_…_naglowek.png` | tagi `PII_TYPE` (IP, CARD, ADDRESS) i polityka `MP_PII_STRING` w ORDERS_LATEST, nadane przez propagację | zadanie 1, PII streaming |
| `04_tagi_customers_current.png` | tagi `PII_TYPE` na 7 kolumnach CUSTOMERS_CURRENT (z dbt) | zadanie 1, PII batch |
| `05_parity.png` | `01_parity`: „Identical in all three engines” | sekcja 5, kryterium sukcesu |
| `06_masking_support.png` | `02_masking`: Snowflake == Spark jako SUPPORT_USER, odmowa DuckDB | zadanie 2 |
| `07a`–`07e_z5_*.png` | notatnik `03_masking_z5`: 22/22 PASS, wiersze per rola, DuckDB, surowe vs MARKETING, SUPPORT bez zmian | zadanie 2 |
| `08_dt_orders_rt_overview.png` | ORDERS_BY_COUNTRY_STATUS_RT: target lag 5 min, tryb Full, WH_TRANSFORM, Iceberg | zadanie 1, opóźnienie |
| `08b_dt_orders_latest_refresh_history.png` | historia odświeżeń ORDERS_LATEST: 100% w docelowym opóźnieniu, odświeżenie co ok. 3 min | zadanie 1, opóźnienie i koszt |
| `09_task_run_dbt.png` | historia taska RUN_DBT: co 15 min, 21–24 s | zadanie 1, opóźnienie batch |
| `10_koszty_snowflake.png` | Cost Management: kredyty per warehouse | sekcja 8, zadanie 1 |
| `11_gcs_landing_customers.png` | pliki NDJSON w buckecie landing | zadanie 1, krok poza Snowflake |
| `12a_gcs_lakehouse_iceberg.png`, `12b_…_orders_events_data.png` | katalogi Iceberg w GCS, pliki Parquet + `metadata/` | zadanie 1, format |
| `13a`, `13b_pubsub_orders_events_bridge*.png` | metryki subskrypcji Pub/Sub czytanej przez bridge | zadanie 1, krok poza Snowflake |
| `14_gcp_budzet.png` | budżet GCP $50, alerty 50/75/90/100% | sekcja 8 |
| `15_floci_bucket.png` | konsola floci, zakładka Storage z bucketem `tbd-2026z-z5-floci` | punkt 11 |


## 12. Zniszczenie środowiska (krok 10)

Najpierw zrobiliśmy zrzuty, PDF-y i końcowy odczyt kosztów, potem `mise run destroy` (`logi/40_destroy.log`, 6,5 min):

| Etap | Wynik |
|---|---|
| lab, `OPS.STOP_ALL()`, `snow dcm purge` + `drop`, `DROP DBT PROJECT`, teardown tabel z dbt | ok |
| `terraform destroy` w `snowflake/` | 211 zasobów usuniętych |
| `DROP WAREHOUSE WH_QUERY` | ok |
| `terraform destroy` w `gcp/` | 17 zasobów usuniętych |
| `terraform destroy` w `bootstrap/` | 12 zasobów usuniętych |

`mise run verify-destroyed` (`logi/41_verify_destroyed.log`):

```
All clean. GCP projects are pending deletion (Google purges them after 30 days; their IDs stay reserved until then).
The Snowflake trial account expires on its own.
```

ID projektów `tbd-2026z-studz5-mgmt` i `tbd-2026z-studz5-data` są zablokowane przez 30 dni. Ponowna budowa wymagałaby
nowego `TF_VAR_team_id`.
