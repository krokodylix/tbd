import marimo

__generated_with = "0.9.0"
app = marimo.App(width="medium")


@app.cell
def _():
    import datetime as dt
    import hashlib
    import re

    import marimo as mo
    import pandas as pd

    from tbd_lakehouse.lab import engines
    from tbd_lakehouse.lab.engines import duckdb_df, snowflake_df_as, spark_df

    # Rejestracja naszego użytkownika w helperach labu (PAT z .secrets/marketing_user.pat).
    engines.DEMO_ROLES["MARKETING_USER"] = "MARKETING"

    mo.md(
        """
        # Zadanie 2 (zespół z5): rola MARKETING i maskowanie

        **Scenariusz:** marketing może segmentować klientów, ale nie może ich zidentyfikować.

        Rola `MARKETING` (użytkownik `MARKETING_USER`) ma własną gałąź w politykach
        `GOVERNANCE.MP_PII_STRING` i `GOVERNANCE.MP_PII_DATE`, które są przypięte do tagu `PII_TYPE`:

        | `PII_TYPE` | Funkcja | Przykład | Po co marketingowi |
        |---|---|---|---|
        | `NAME` | co drugi znak | `Kowalski` → `K*w*l*k*` | nic konkretnego: nazwisko jest nieczytelne |
        | `EMAIL` | **własna:** pseudonim części lokalnej (8 znaków SHA-256) + prawdziwa domena | `jan@wp.pl` → `1a2b3c4d@wp.pl` | segment wg dostawcy poczty; pseudonim jest stały, więc da się liczyć i łączyć |
        | `PHONE` | **własna:** każda cyfra → `#`, format zostaje | `+48 600 100 200` → `+## ### ### ###` | format zdradza kraj/typ numeru, ale nie numer |
        | `ADDRESS` | pierwszy i ostatni znak | `00-001` → `0****1` | brak |
        | `DOB` | **własna:** dekada urodzenia | `1987-06-14` → `1980-01-01` | grupy wiekowe |
        | `IP` | tylko sieć /16 | `10.1.2.3` → `10.1.0.0` | przybliżona geolokalizacja |
        | `CARD` | całkowite ukrycie (NULL zostaje NULL) | `0322` → `****` | brak |

        Kolumny bez tagu (`city`, `country`, `customer_id`) zostają jawne: to cechy do segmentacji.
        """
    )
    return dt, duckdb_df, hashlib, mo, pd, re, snowflake_df_as, spark_df


@app.cell
def _(dt, hashlib, mo, re):
    # Te same funkcje co w snowflake/sql/mp_pii_*.sql, napisane ponownie w Pythonie.
    def m_name(v):  # REGEXP_REPLACE(val, '(.).', '\\1*')
        return None if v is None else re.sub(r"(.).", r"\1*", v)

    def m_email(v):  # LEFT(SHA2(LOWER(SPLIT_PART(val,'@',1))), 8) || '@' || LOWER(SPLIT_PART(val,'@',2))
        if v is None:
            return None
        parts = v.split("@")
        local, domain = parts[0], (parts[1] if len(parts) > 1 else "")
        return hashlib.sha256(local.lower().encode()).hexdigest()[:8] + "@" + domain.lower()

    def m_phone(v):  # REGEXP_REPLACE(val, '[0-9]', '#')
        return None if v is None else re.sub(r"[0-9]", "#", v)

    def m_address(v):  # LEFT(val,1) || REPEAT('*', GREATEST(LENGTH(val)-2,0)) || RIGHT(val,1)
        if v is None:
            return None
        return v[:1] + "*" * max(len(v) - 2, 0) + v[-1:]

    def m_ip(v):  # SPLIT_PART(val,'.',1) || '.' || SPLIT_PART(val,'.',2) || '.0.0'
        if v is None:
            return None
        p = v.split(".")
        return p[0] + "." + (p[1] if len(p) > 1 else "") + ".0.0"

    def m_card(v):  # IFF(val IS NULL, NULL, '****')
        return None if v is None else "****"

    def m_dob(v):  # DATE_FROM_PARTS(FLOOR(YEAR(val)/10)*10, 1, 1)
        return None if v is None else dt.date(v.year // 10 * 10, 1, 1)

    customer_cols = {"FIRST_NAME": m_name, "LAST_NAME": m_name, "EMAIL": m_email, "PHONE": m_phone,
                     "DATE_OF_BIRTH": m_dob, "STREET": m_address, "POSTAL_CODE": m_address}
    order_cols = {"CARD_LAST4": m_card, "IP_ADDRESS": m_ip, "SHIPPING_STREET": m_address,
                  "SHIPPING_POSTAL_CODE": m_address}

    mo.md(f"Przykłady: `{m_name('Kowalski')}`, `{m_email('jan@wp.pl')}`, `{m_phone('+48 600 100 200')}`, "
          f"`{m_address('00-001')}`, `{m_dob(dt.date(1987, 6, 14))}`, `{m_ip('10.1.2.3')}`")
    return customer_cols, order_cols


@app.cell
def _(pd):
    def norm(v):
        """Spark i konektor Snowflake zwracają daty/NULL-e w różnych typach: porównujemy tekst."""
        if v is None or (not isinstance(v, str) and pd.isna(v)):
            return None
        if hasattr(v, "date") and callable(v.date):  # Timestamp/datetime -> date
            v = v.date()
        return str(v)

    def to_date(v):
        if v is None or (not isinstance(v, str) and pd.isna(v)):
            return None
        return pd.Timestamp(v).date()

    def check(raw, masked, key, funcs, engine):
        """PASS/FAIL per kolumna: każda zamaskowana wartość == funkcja(surowa wartość)."""
        r = raw.set_index(key)
        m = masked.set_index(key)
        rows = []
        for col, f in funcs.items():
            bad = []
            for k in r.index:
                raw_v = r.at[k, col]
                raw_v = to_date(raw_v) if col == "DATE_OF_BIRTH" else (None if pd.isna(raw_v) else raw_v)
                exp = norm(f(raw_v))
                got = norm(m.at[k, col]) if k in m.index else "<brak wiersza>"
                if exp != got:
                    bad.append(f"{k}: oczekiwano {exp!r}, jest {got!r}")
            rows.append({"silnik": engine, "kolumna": col, "wierszy": len(r.index),
                         "wynik": "PASS" if not bad else "FAIL", "rozbieżności": "; ".join(bad[:3])})
        return pd.DataFrame(rows)

    def upper_cols(df):
        df = df.copy()
        df.columns = [c.upper() for c in df.columns]
        return df

    def same_values(a, b):
        """Te same wartości po normalizacji typów (data/Timestamp/NULL)."""
        b = b[a.columns]
        return a.shape == b.shape and all(norm(x) == norm(y) for x, y in zip(a.values.ravel(), b.values.ravel()))
    return check, same_values, upper_cols


@app.cell
def _(mo, snowflake_df_as):
    # Wybór tych samych wierszy: klucze ustalamy raz (jako PII_ADMIN_USER), potem filtrujemy po nich wszędzie.
    cust_ids = snowflake_df_as(
        "SELECT customer_id FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT ORDER BY customer_id LIMIT 10",
        "PII_ADMIN_USER")["CUSTOMER_ID"].tolist()
    order_ids = snowflake_df_as(
        "SELECT order_id FROM LAKEHOUSE.SILVER.ORDERS_LATEST "  # 5 zamówień z kartą i 5 bez (NULL)
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY card_last4 IS NULL ORDER BY order_id) <= 5 ORDER BY order_id",
        "PII_ADMIN_USER")["ORDER_ID"].tolist()
    in_c = ", ".join(f"'{c}'" for c in cust_ids)
    in_o = ", ".join(f"'{o}'" for o in order_ids)
    sql_c = ("SELECT customer_id, first_name, last_name, email, phone, date_of_birth, street, postal_code, city, country "
             f"FROM {{db}}.SILVER.CUSTOMERS_CURRENT WHERE customer_id IN ({in_c}) ORDER BY customer_id")
    sql_o = ("SELECT order_id, card_last4, ip_address, shipping_street, shipping_postal_code, shipping_country "
             f"FROM {{db}}.SILVER.ORDERS_LATEST WHERE order_id IN ({in_o}) ORDER BY order_id")
    mo.md(f"Klienci: `{cust_ids[0]}` … `{cust_ids[-1]}` ({len(cust_ids)}), zamówienia: {len(order_ids)}.")
    return sql_c, sql_o


@app.cell
def _(mo, snowflake_df_as, spark_df, sql_c, sql_o, upper_cols):
    # Odczyt jako PII_ADMIN_USER (surowe) i MARKETING_USER, w Snowflake i w Sparku (Horizon Scan Plan).
    sf_raw_c = snowflake_df_as(sql_c.format(db="LAKEHOUSE"), "PII_ADMIN_USER")
    sf_mkt_c = snowflake_df_as(sql_c.format(db="LAKEHOUSE"), "MARKETING_USER")
    sp_raw_c = upper_cols(spark_df(sql_c, "PII_ADMIN_USER"))
    sp_mkt_c = upper_cols(spark_df(sql_c, "MARKETING_USER"))
    sf_raw_o = snowflake_df_as(sql_o.format(db="LAKEHOUSE"), "PII_ADMIN_USER")
    sf_mkt_o = snowflake_df_as(sql_o.format(db="LAKEHOUSE"), "MARKETING_USER")
    sp_raw_o = upper_cols(spark_df(sql_o, "PII_ADMIN_USER"))
    sp_mkt_o = upper_cols(spark_df(sql_o, "MARKETING_USER"))
    mo.vstack([
        mo.md("## SILVER.CUSTOMERS_CURRENT (ścieżka batch, tagi z dbt `meta`)"),
        mo.hstack([mo.vstack([mo.md("**Snowflake, PII_ADMIN_USER (surowe)**"), sf_raw_c]),
                   mo.vstack([mo.md("**Snowflake, MARKETING_USER**"), sf_mkt_c])], widths="equal"),
        mo.md("**Spark (Horizon), MARKETING_USER**"), sp_mkt_c,
        mo.md("## SILVER.ORDERS_LATEST (ścieżka streaming, tagi propagowane z bronze)"),
        mo.hstack([mo.vstack([mo.md("**Snowflake, PII_ADMIN_USER (surowe)**"), sf_raw_o]),
                   mo.vstack([mo.md("**Snowflake, MARKETING_USER**"), sf_mkt_o])], widths="equal"),
        mo.md("**Spark (Horizon), MARKETING_USER**"), sp_mkt_o,
    ])
    return sf_mkt_c, sf_mkt_o, sf_raw_c, sf_raw_o, sp_mkt_c, sp_mkt_o, sp_raw_c, sp_raw_o


@app.cell
def _(check, customer_cols, mo, order_cols, pd, same_values, sf_mkt_c, sf_mkt_o, sf_raw_c, sf_raw_o, sp_mkt_c, sp_mkt_o, sp_raw_c, sp_raw_o):
    results = pd.concat([
        check(sf_raw_c, sf_mkt_c, "CUSTOMER_ID", customer_cols, "Snowflake").assign(tabela="CUSTOMERS_CURRENT"),
        check(sp_raw_c, sp_mkt_c, "CUSTOMER_ID", customer_cols, "Spark").assign(tabela="CUSTOMERS_CURRENT"),
        check(sf_raw_o, sf_mkt_o, "ORDER_ID", order_cols, "Snowflake").assign(tabela="ORDERS_LATEST"),
        check(sp_raw_o, sp_mkt_o, "ORDER_ID", order_cols, "Spark").assign(tabela="ORDERS_LATEST"),
    ], ignore_index=True)[["tabela", "silnik", "kolumna", "wierszy", "wynik", "rozbieżności"]]
    # Surowe dane w Sparku muszą być takie same jak w Snowflake (to te same pliki Iceberg).
    same_raw = same_values(sf_raw_c, sp_raw_c) and same_values(sf_raw_o, sp_raw_o)
    all_pass = (results["wynik"] == "PASS").all()
    mo.vstack([
        mo.md("## Kontrola: zamaskowana wartość == nasza funkcja(surowa wartość)"),
        mo.callout(mo.md(f"**{'PASS' if all_pass else 'FAIL'}**: {int((results['wynik'] == 'PASS').sum())}/{len(results)} "
                         f"kolumn zgodnych. Surowe dane Snowflake == Spark: **{same_raw}**"),
                   kind="success" if all_pass else "danger"),
        results,
    ])
    return


@app.cell
def _(mo, pd, snowflake_df_as):
    q = ("SELECT country, COUNT(*) AS n FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT GROUP BY country ORDER BY country")
    by_country = pd.concat([
        snowflake_df_as(q, u).set_index("COUNTRY")["N"].rename(u)
        for u in ["PII_ADMIN_USER", "MARKETING_USER", "SUPPORT_USER"]
    ], axis=1).fillna(0).astype(int)
    by_country.loc["RAZEM"] = by_country.sum()
    mo.vstack([
        mo.md(
            """
            ## Które wiersze `CUSTOMERS_CURRENT` widzi MARKETING i dlaczego

            Na tabeli wisi row access policy `GOVERNANCE.RAP_SUPPORT_COUNTRY` (dołączana przez dbt,
            makro `attach_row_access('country')`):

            ```sql
            CURRENT_ROLE() IN ('PII_ADMIN', 'PIPELINE_ADMIN', 'ANALYST', 'ACCOUNTADMIN', 'MARKETING')
            OR EXISTS (SELECT 1 FROM GOVERNANCE.SUPPORT_COUNTRY_MAP m
                       WHERE m.user_name = CURRENT_USER() AND m.country = country)
            ```

            Dodaliśmy `MARKETING` do `all_rows_roles` (`snowflake/governance.tf`), więc rola widzi
            **wszystkie kraje**: segmentacja potrzebuje pełnej bazy, a identyfikację blokuje maskowanie.
            Bez tego MARKETING nie miałby wpisu w `SUPPORT_COUNTRY_MAP` i widziałby **0 wierszy**.
            `SUPPORT_USER` dalej widzi tylko PL i NL.
            """
        ),
        by_country,
    ])
    return


@app.cell
def _(duckdb_df, mo, pd):
    rows = []
    for _user in ["MARKETING_USER", "ANALYST_USER"]:
        for _t in ["SILVER.CUSTOMERS_CURRENT", "SILVER.ORDERS_LATEST"]:
            try:
                duckdb_df(f"SELECT * FROM {{db}}.{_t} LIMIT 1", _user)
                rows.append({"użytkownik": _user, "tabela": _t, "wynik": "FAIL: DuckDB przeczytał chronioną tabelę", "błąd": ""})
            except Exception as e:  # oczekiwane
                rows.append({"użytkownik": _user, "tabela": _t, "wynik": "PASS: odmowa", "błąd": str(e)[:160]})
    try:
        _n = len(duckdb_df("SELECT * FROM {db}.GOLD.CUSTOMER_LTV LIMIT 5", "MARKETING_USER"))
        rows.append({"użytkownik": "MARKETING_USER", "tabela": "GOLD.CUSTOMER_LTV (bez PII)",
                     "wynik": f"OK: odczytano {_n} wierszy", "błąd": ""})
    except Exception as e:
        rows.append({"użytkownik": "MARKETING_USER", "tabela": "GOLD.CUSTOMER_LTV (bez PII)", "wynik": "błąd", "błąd": str(e)[:160]})
    duck = pd.DataFrame(rows)
    ok = duck["wynik"].str.startswith(("PASS", "OK")).all()
    mo.vstack([
        mo.md("## DuckDB nadal nie dostaje tabel chronionych\n\nDuckDB nie umie planowania skanu po stronie serwera, "
              "więc Horizon odmawia mu tabel z politykami. Tabele gold są bez PII, więc może je czytać."),
        mo.callout(mo.md(f"**{'PASS' if ok else 'FAIL'}**"), kind="success" if ok else "danger"),
        duck,
    ])
    return


@app.cell
def _(dt, mo, pd, snowflake_df_as):
    # SUPPORT_USER po naszych zmianach: te same funkcje co wcześniej i tylko kraje PL/NL.
    def s_name(v): return None if v is None else v[:1] + "***"
    def s_email(v): return None if v is None else "***@" + (v.split("@")[1] if "@" in v else "")
    def s_phone(v): return None if v is None else "***" + "".join(ch for ch in v if ch.isdigit())[-4:]
    def s_dob(v): return None if v is None else str(dt.date(pd.Timestamp(v).year, 1, 1))

    _q = ("SELECT customer_id, first_name, email, phone, date_of_birth, street, country "
          "FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT WHERE country IN ('PL', 'NL') ORDER BY customer_id LIMIT 10")
    _raw = snowflake_df_as(_q, "PII_ADMIN_USER").set_index("CUSTOMER_ID")
    _sup = snowflake_df_as(_q, "SUPPORT_USER").set_index("CUSTOMER_ID")
    _funcs = {"FIRST_NAME": s_name, "EMAIL": s_email, "PHONE": s_phone,
              "DATE_OF_BIRTH": s_dob, "STREET": lambda v: None if v is None else "***"}
    _rows = []
    for _c, _f in _funcs.items():
        _bad = [k for k in _raw.index if str(_f(_raw.at[k, _c])) != str(_sup.at[k, _c])]
        _rows.append({"kolumna": _c, "wynik": "PASS" if not _bad else "FAIL", "rozbieżności": ", ".join(_bad[:3])})
    _countries = set(snowflake_df_as("SELECT DISTINCT country FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT",
                                     "SUPPORT_USER")["COUNTRY"])
    _rows.append({"kolumna": "kraje widoczne dla SUPPORT_USER", "wynik": "PASS" if _countries <= {"PL", "NL"} else "FAIL",
                  "rozbieżności": ", ".join(sorted(_countries))})
    support = pd.DataFrame(_rows)
    mo.vstack([
        mo.md("## SUPPORT_USER widzi to samo co przed zmianą"),
        mo.callout(mo.md(f"**{'PASS' if (support['wynik'] == 'PASS').all() else 'FAIL'}**"),
                   kind="success" if (support["wynik"] == "PASS").all() else "danger"),
        mo.hstack([mo.vstack([mo.md("**PII_ADMIN_USER**"), _raw.reset_index()]),
                   mo.vstack([mo.md("**SUPPORT_USER**"), _sup.reset_index()])], widths="equal"),
        support,
    ])
    return


if __name__ == "__main__":
    app.run()
