# Zadanie 3: lokalny emulator chmury – floci (zespół 05)

Środowisko lokalne: Docker (`floci/floci:2.4.0` na porcie `4566`), Terraform `1.14` (provider `hashicorp/aws ~> 6.0`) uruchamiany przez `mise`.
Ruch przekierowany z AWS na lokalny emulator za pomocą zmiennych środowiskowych (`AWS_ENDPOINT_URL=http://localhost.floci.io:4566`, `AWS_REGION=eu-central-1`, fikcyjne klucze `test`).

## 1. Wdrożenie i weryfikacja bucketa S3

W pliku `floci/main.tf` zdefiniowaliśmy zasób `aws_s3_bucket` o nazwie `tbd-2026z-05-floci` (bez wpisywania kluczy i endpointów w kodzie Terraforma). Polecenia `terraform init` i `terraform apply` utworzyły bucket lokalnie w kilka sekund. Po sprawdzeniu zasobu  (`http://localhost:4566/_floci/ui` -> Storage) usunęliśmy go poleceniem `terraform destroy` i zatrzymaliśmy kontenery.

![Bucket S3 w lokalnej konsoli floci](zrzuty/15_floci.png)

## 2. Jak emulator pomaga w projekcie i czego nie zastąpi

### W czym pomaga lokalny emulator:
* **Koszty:** Testowanie i poprawianie konfiguracji Terraforma odbywa się lokalnie, więc nie zużywa kredytów w płatnej chmurze (GCP / Snowflake). Błędy składniowe czy brakujące zależności wyłapujemy za darmo przed właściwym wdrożeniem.
* **Czas developmentu:** Operacje `terraform apply` i `terraform destroy` wykonują się w kilka sekund w pamięci kontenera, zamiast czekać po kilka minut na utworzenie projektów, kont serwisowych czy propagację uprawnień IAM.
* **CI/CD i praca offline:** Pozwala uruchamiać automatyczne testy infrastruktury w pipeline'ach (np. GitHub Actions) bez podpinania prawdziwych kluczy z dostępem do konta rozliczeniowego oraz umożliwia pracę nad kodem bez połączenia z siecią.

### Czego nie zastąpi i co trzeba przetestować na prawdziwej chmurze:
* **Integracji między chmurami (GCP ↔ Snowflake):** `floci` emuluje tylko AWS, więc nie przetestujemy na nim rzeczywistego połączenia między Google Cloud a Snowflake — np. autoryzacji Storage Integration (`SI_LANDING`), konfiguracji External Volume (`EV_LAKEHOUSE`) dla tabel Iceberg, wydawania poświadczeń przez Horizon dla Sparka ani wyzwalania Snowpipe przez powiadomienia GCP Pub/Sub.
* **Rzeczywistych opóźnień i limitów (Quotas):** Emulator nie oddaje realnej przepustowości sieci, opóźnień w odświeżaniu Dynamic Tables (`TARGET_LAG`) czy ładowaniu plików przez Snowpipe, ani ograniczeń platformy.
* **Uprawnień IAM i polityk bezpieczeństwa:** Emulatory często upraszczają weryfikację uprawnień. Rzeczywiste działanie Row Access Policy (`RAP_SUPPORT_COUNTRY`), dynamicznego maskowania kolumn przez Horizon Scan Plan oraz blokady odczytu przez DuckDB trzeba zawsze zweryfikować na docelowym środowisku chmurowym.