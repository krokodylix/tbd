# Punkt 11: lokalny emulator chmury floci (zespół z5)

**Cel:** postawić bucket S3 tym samym kodem Terraform, którym budowalibyśmy go w AWS, ale w emulatorze
[floci](https://github.com/floci-io/floci) uruchomionym na laptopie, bez kosztów i bez konta w chmurze.

Pliki:
- [`floci/compose.yml`](floci/compose.yml): kontener `floci/floci:2.4.0` na porcie 4566
- [`floci/main.tf`](floci/main.tf): provider `hashicorp/aws ~> 6.0` (region `eu-central-1`, bez endpointu i kluczy w kodzie) i bucket `tbd-2026z-z5-floci`
- [`floci/env.sh`](floci/env.sh): zmienne `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`

## 1. Przebieg

```bash
cd floci
docker compose up -d
source env.sh                      # AWS_ENDPOINT_URL=http://localhost.floci.io:4566, klucze test/test
mise exec -- terraform init
mise exec -- terraform apply
# konsola: http://localhost:4566/_floci/ui → Storage
mise exec -- terraform destroy
docker rm -f floci-aws-ui
docker compose down
```

Provider nie zawiera adresu emulatora. Wszystkie wywołania AWS kieruje do floci zmienna `AWS_ENDPOINT_URL`, a
`*.localhost.floci.io` wskazuje na `127.0.0.1`. Ten sam `main.tf` bez tej zmiennej (i z prawdziwymi kluczami)
utworzyłby bucket w prawdziwym AWS.

| Krok | Wynik | Czas | Log |
|---|---|---|---|
| `docker compose up -d` | <!-- TODO --> | <!-- TODO --> | `logi/50_floci_up.txt` |
| `terraform init` | <!-- TODO: wersja providera aws --> | <!-- TODO --> | `logi/51_floci_init.txt` |
| `terraform apply` | <!-- TODO: np. 1 do dodania, „Apply complete! Resources: 1 added” --> | <!-- TODO --> | `logi/52_floci_apply.txt` |
| `terraform destroy` | <!-- TODO: „Destroy complete! Resources: 1 destroyed” --> | <!-- TODO --> | `logi/53_floci_destroy.txt` |

## 2. Bucket w konsoli floci

Konsola (`http://localhost:4566/_floci/ui`, zakładka **Storage**) pokazuje bucket `tbd-2026z-z5-floci`:

![Bucket tbd-2026z-z5-floci w konsoli floci](zrzuty/15_floci_bucket.png)

## 3. Jak emulator pomógłby w tym projekcie, a czego nie zastąpi

Floci emuluje AWS, a nasz projekt działa na GCP i Snowflake, więc poniżej chodzi o emulator tego samego rodzaju
dla naszego stosu (dla GCP istnieją np. emulator Pub/Sub z `gcloud` i `fake-gcs-server`).

**Koszt.** Na prawdziwej chmurze wydaliśmy 2,77 kredytu Snowflake (ok. $10,80) i $0 w GCP (sekcja 8 sprawozdania).
Większość kredytów to czas, w którym środowisko po prostu działało (dynamic tables i task dbt na `WH_TRANSFORM`,
ok. 0,42 kredytu/h). Każda próba, poprawka i ponowne `mise run test` kosztują. W emulatorze błędy w Terraform,
literówki w nazwach i powtarzanie `apply`/`destroy` są darmowe. Emulator usuwa też ryzyko, że pomyłka
(np. brak `mise run stop`) zje budżet.

**Czas pracy.** `mise run bootstrap` trwał u nas 3 min 53 s, `mise run gcp` 4 min 23 s, a `mise run destroy` 6,5 min.
W emulatorze `apply` jednego bucketu trwa sekundy, więc pętla „zmiana → apply → sprawdzenie” jest kilkadziesiąt
razy krótsza. Do tego dochodzi powtarzalność: po `destroy` w GCP ID projektów są zablokowane przez 30 dni i ponowna
budowa wymaga nowego `TF_VAR_team_id`, a emulator można postawić od zera w każdej chwili.

**CI.** W pipeline'ie CI (np. GitHub Actions) emulator uruchamia się jako kontener usługi. Każdy pull request
może wtedy przejść `terraform plan`/`apply`/`destroy` oraz testy generatorów i bridge'a (zapis plików do bucketu,
publikacja i odczyt z Pub/Sub) bez sekretów chmurowych, bez konta rozliczeniowego i bez ryzyka, że równoległe
przebiegi będą sobie przeszkadzać.

**Czego emulator nie zastąpi, czyli co i tak trzeba sprawdzić w prawdziwej chmurze:**

| Obszar | Dlaczego tylko w chmurze |
|---|---|
| Snowflake | nie ma emulatora: Snowpipe, Snowpipe Streaming, dynamic tables, task dbt, Iceberg w `EV_LAKEHOUSE`, Horizon (Iceberg REST, Scan Plan API) to usługi zarządzane |
| Integracje między chmurami | powiadomienia GCS → Pub/Sub → `NI_LANDING`, odczyt bucketu przez `SI_LANDING`, uprawnienia IAM kont serwisowych Snowflake (`snowflake/gcp_iam.tf`), poświadczenia wydawane Sparkowi przez Horizon |
| IAM i bezpieczeństwo | emulator zwykle akceptuje każde poświadczenie (`test`/`test`) i nie egzekwuje polityk, więc nie wykryje brakującego grantu, np. `USAGE` na external volume z zadania 2 |
| Maskowanie i row access policy | polityki `MP_PII_*`, `RAP_SUPPORT_COUNTRY` i propagacja tagów działają tylko w Snowflake (testy 5 i 6) |
| Opóźnienia i wydajność | czasy z raportu lineage (Snowpipe 1–4 min, lag dynamic tables 5 min, task dbt co 15 min) są własnością prawdziwych usług |
| Koszty, limity i rozliczenia | budżety, resource monitor `RM_LAB`, kwoty API, aktywacja API w projekcie, konto rozliczeniowe z kuponu |
| Zgodność API | emulator implementuje podzbiór API i może różnić się w szczegółach (błędy, spójność, nowe funkcje providera) |

Emulator nadaje się więc do szybkiego i darmowego sprawdzania kodu infrastruktury i logiki aplikacji,
a test końcowy (`mise run up` + `mise run test`) i tak trzeba wykonać na prawdziwym GCP i Snowflake.
