# Zadanie 2: własna rola i maskowanie (zespół z5)

**Scenariusz:** zespół marketingu może segmentować klientów, ale nie może ich zidentyfikować.
Dodaliśmy rolę `MARKETING` z użytkownikiem `MARKETING_USER` i zdecydowaliśmy, co widzi.

Pliki:
- zmiany w Terraform: [`zadanie2/zmiany_terraform.diff`](zadanie2/zmiany_terraform.diff)
- notatnik: [`zadanie2/03_masking_z5.py`](zadanie2/03_masking_z5.py), w repozytorium `lab/notebooks/03_masking_z5.py`
- wynik wykonania notatnika: [`zadanie2/03_masking_z5_wynik.txt`](zadanie2/03_masking_z5_wynik.txt) i [`notatnik/03_masking_z5.html`](notatnik/03_masking_z5.html)

## 1. Rola i użytkownik w Terraform

| Zmiana | Plik | Po co |
|---|---|---|
| `MARKETING` w `local.roles`, `MARKETING_USER = "MARKETING"` w `local.demo_users` | `snowflake/roles.tf` | tworzy rolę, użytkownika serwisowego (bez ról drugorzędnych), PAT w `.secrets/marketing_user.pat`, politykę uwierzytelniania PAT oraz granty na bazę, schematy, `WH_QUERY`, bronze i *future grants* w BRONZE/SILVER/GOLD |
| `MARKETING` w liście ról z `USAGE` na `EV_LAKEHOUSE` | `snowflake/roles.tf` | bez tego Horizon nie wyda Sparkowi poświadczeń do plików Iceberg (*vended credentials*) |
| nowy zasób `marketing_existing_select` (`GRANT SELECT ON ALL ICEBERG/DYNAMIC TABLES IN SCHEMA SILVER/GOLD`) | `snowflake/roles.tf` | *future grants* obejmują tylko nowe obiekty. Dynamic tables i tabele dbt już istniały, więc bez tego `MARKETING` nie czytałby `ORDERS_LATEST` i tabel gold (tabele dbt dostałyby uprawnienia dopiero po kolejnym przebiegu dbt) |
| `MARKETING` w `all_rows_roles` | `snowflake/governance.tf` | row access policy `RAP_SUPPORT_COUNTRY`: bez tego marketing widziałby 0 wierszy `CUSTOMERS_CURRENT`, bo nie ma wpisu w `SUPPORT_COUNTRY_MAP` |
| gałąź `WHEN CURRENT_ROLE() = 'MARKETING'` | `snowflake/sql/mp_pii_string.sql`, `snowflake/sql/mp_pii_date.sql` | funkcje maskujące |

`terraform plan` przed wdrożeniem: **34 do dodania, 3 do zmiany w miejscu (dwie polityki maskowania i row access policy), 0 do usunięcia**
(`logi/20_marketing_plan.log`). Wdrożenie przez `mise run snowflake`. Druga, drobna poprawka (NULL w `CARD`) to 1 zmiana w miejscu.

**Dlaczego wszystkie wiersze?** Segmentacja (np. wg kraju, grupy wiekowej, dostawcy poczty) wymaga pełnej
bazy klientów. Identyfikację blokuje maskowanie kolumn, a nie filtr wierszy. Kolumny bez tagu `PII_TYPE`
(`customer_id`, `city`, `country`) zostają jawne. `country` i tak nie może być maskowany, bo jest argumentem row access policy.

## 2. Funkcje maskujące

| `PII_TYPE` | Funkcja (SQL) | Przykład | Uzasadnienie |
|---|---|---|---|
| `NAME` | co drugi znak: `REGEXP_REPLACE(val, '(.).', '\\1*')` | `Kowalski` → `K*w*l*k*` | funkcja wymagana w zadaniu |
| `EMAIL` | **własna:** `LEFT(SHA2(LOWER(SPLIT_PART(val,'@',1))), 8) \|\| '@' \|\| LOWER(SPLIT_PART(val,'@',2))` | `heinzjrgen.nerger70@web.de` → `0d8a1642@web.de` | pseudonim jest stały (da się liczyć unikalnych i łączyć), a domena pozwala segmentować wg dostawcy poczty |
| `PHONE` | **własna:** `REGEXP_REPLACE(val, '[0-9]', '#')` | `+49 (0) 1157 772316` → `+## (#) #### ######` | zostaje format numeru (kraj, komórka/stacjonarny), ale żadna cyfra |
| `ADDRESS` | pierwszy i ostatni znak | `07879` → `0***9` | adres jest marketingowi zbędny |
| `DOB` | **własna:** dekada urodzenia `DATE_FROM_PARTS(FLOOR(YEAR(val)/10)*10, 1, 1)` | `1970-07-19` → `1970-01-01` | grupy wiekowe; rok urodzenia (jak u `SUPPORT`) byłby zbyt dokładny w połączeniu z miastem |
| `IP` | sieć /16: `SPLIT_PART(val,'.',1) \|\| '.' \|\| SPLIT_PART(val,'.',2) \|\| '.0.0'` | `43.160.75.140` → `43.160.0.0` | przybliżona geolokalizacja |
| `CARD` | `IFF(val IS NULL, NULL, '****')` | `0322` → `****` | marketingowi niepotrzebne; NULL (płatność bez karty) zostaje NULL |

Mamy 7 różnych funkcji, w tym 3 własne (`EMAIL`, `PHONE`, `DOB`). Funkcje są wpisane bezpośrednio w polityki, bez UDF,
więc Horizon stosuje je także przy odczycie przez Sparka (Scan Plan API).

## 3. Dowód: notatnik `03_masking_z5.py`

Notatnik rejestruje użytkownika (`engines.DEMO_ROLES["MARKETING_USER"] = "MARKETING"`), wybiera 10 klientów
i 10 zamówień (5 z kartą, 5 bez) i czyta je jako `PII_ADMIN_USER` (surowe) oraz jako `MARKETING_USER`,
**w Snowflake** (`snowflake_df_as`) i **w Sparku przez Horizon** (`spark_df`). Każdą funkcję napisaliśmy
ponownie w Pythonie i sprawdziliśmy, czy każda zamaskowana wartość równa się funkcji zastosowanej do wartości surowej.

| Tabela | Ścieżka | Kolumny | Snowflake | Spark (Horizon) |
|---|---|---|---|---|
| `SILVER.CUSTOMERS_CURRENT` | batch, tagi `MANUAL` z dbt | `FIRST_NAME`, `LAST_NAME`, `EMAIL`, `PHONE`, `DATE_OF_BIRTH`, `STREET`, `POSTAL_CODE` | 7 × PASS | 7 × PASS |
| `SILVER.ORDERS_LATEST` | streaming, tagi `PROPAGATED` | `CARD_LAST4`, `IP_ADDRESS`, `SHIPPING_STREET`, `SHIPPING_POSTAL_CODE` | 4 × PASS | 4 × PASS |

Razem **22/22 PASS**. Surowe dane w Snowflake i w Sparku są identyczne (te same pliki Iceberg).

![Kontrola 22/22 PASS](zrzuty/07a_z5_kontrola_pass.png)

Zrzut pokazuje pierwszą stronę tabeli (10 z 22 wierszy). Pełna tabela jest w `zadanie2/03_masking_z5_wynik.txt` i w eksporcie HTML.
Surowe dane obok widoku MARKETING (Snowflake): `Heinz-Jürgen` → `H*i*z*J*r*e*`, `heinzjrgen.nerger70@web.de` → `0d8a1642@web.de`:

![Surowe dane i widok MARKETING](zrzuty/07d_z5_marketing_vs_surowe.png)

**Wiersze widoczne w `CUSTOMERS_CURRENT`** (row access policy `RAP_SUPPORT_COUNTRY`):

| Kraj | PII_ADMIN_USER | MARKETING_USER | SUPPORT_USER |
|---|---|---|---|
| DE | 713 | 713 | 0 |
| NL | 738 | 738 | 738 |
| PL | 774 | 774 | 774 |
| **razem** | **2225** | **2225** | **1512** |

Liczby pochodzą z ostatniego uruchomienia notatnika (16:44). Generator przez cały czas dodawał nowych klientów, więc na
zrzucie poniżej, zrobionym ok. 20 min wcześniej, jest 2097 / 2097 / 1408, a w pierwszym uruchomieniu było 2061 / 2061 / 1367.
Proporcja zawsze była ta sama: MARKETING widzi tyle co PII_ADMIN, SUPPORT nie widzi DE.

![Wiersze widoczne per rola](zrzuty/07b_z5_wiersze_rap.png)

**DuckDB** nadal dostaje odmowę (`Binder Error: Unable to plan scan for table …`) na `CUSTOMERS_CURRENT`
i `ORDERS_LATEST`, zarówno jako `MARKETING_USER`, jak i `ANALYST_USER`. Tabelę `GOLD.CUSTOMER_LTV`, która nie zawiera PII, czyta bez problemu.

![DuckDB odmawia tabel chronionych](zrzuty/07c_z5_duckdb.png)

**`SUPPORT_USER` widzi to samo co przed zmianą:** imię `M***`, e-mail `***@yahoo.com`, telefon `***0706`,
rok urodzenia, adres `***`, tylko kraje PL i NL. Wszystkie kontrole PASS.

![SUPPORT_USER bez zmian](zrzuty/07e_z5_support_bez_zmian.png)

Dla porównania oryginalny notatnik `02_masking` (Snowflake i Spark jako `SUPPORT_USER`, z odmową DuckDB) po naszych zmianach
działa tak samo jak wcześniej. Pełne wyniki dla trzech użytkowników demo są w `dane/masking_02.md`.

![Notatnik 02_masking jako SUPPORT_USER](zrzuty/06_masking_support.png)

## 4. Nic nie zepsuliśmy

`mise run test` po wdrożeniu roli MARKETING (`logi/30_test.log`):

```
1 Infra              PASS     4 test(s)
2 Batch path         PASS     5 test(s)
3 Streaming path     PASS     4 test(s)
4 Parity             PASS     3 test(s)
5 Masking            PASS     14 test(s)
6 Tag propagation    PASS     5 test(s)
7 Guardrails         PASS     7 test(s)
```

## 5. Wnioski

- Maskowanie oparte na tagu skaluje się dobrze: jedna gałąź `WHEN CURRENT_ROLE() = 'MARKETING'` w dwóch politykach
  objęła wszystkie oznaczone kolumny we wszystkich warstwach, także te, które dostały tag przez propagację.
- Sama rola to za mało. Trzeba też pamiętać o `USAGE` na external volume (Horizon/Spark), o grantach na **istniejące**
  tabele (future grants ich nie obejmują) i o row access policy (domyślnie nowa rola nie widzi żadnego wiersza).
- Pseudonimizacja (`EMAIL`) zachowuje użyteczność analityczną (liczenie, łączenie), ale przy krótkim skrócie
  (8 znaków hex, 2³² wartości) i słowniku typowych adresów jest podatna na atak słownikowy. W produkcji użylibyśmy sekretnej soli (HMAC).
