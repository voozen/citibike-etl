# Citi Bike NYC 2023 – Big Data (HDFS + Hadoop MapReduce + 2x MongoDB TLS/Auth + Web Scraping)

Kompleksowa aplikacja w języku Python realizująca pełny potok Big Data na ocenę **5.0** dla przejazdów rowerów miejskich sieci **Citi Bike w Nowym Jorku** za rok 2023 (**6,87 GB** rozpakowanych plików CSV, ponad **35,07 mln** przejazdów) wzbogaconych o dane pogodowe i systemowe pozyskiwane metodą **Web Scrapingu**.

## Autorzy
- Krzysztof Mazur
- Bartosz Oliwiak

## Architektura systemu (ocena 5.0)
1. **Główny zbiór danych w HDFS (`> 5 GB`):**
   - Pobieranie rocznego archiwum `2023-citibike-tripdata.zip` z AWS S3 z weryfikacją sumy kontrolnej SHA-256 i rozpakowanie 40 plików CSV (`6,87 GB`).
   - Idempotentne przesyłanie plików CSV do rozproszonego systemu plików **Apache HDFS** (`/citibike/2023/raw`).
2. **Przetwarzanie w Apache Hadoop MapReduce (Hadoop Streaming w Pythonie):**
   - `citibike/mr_mapper.py` – strumieniowa walidacja, czyszczenie rekordów, konwersja strefy czasowej `America/New_York -> UTC` z obsługą zmiany czasu (DST) oraz częściowa agregacja wewnątrz mappera (*in-mapper combining*).
   - `citibike/mr_reducer.py` – łączny **Combiner** i **Reducer** wykorzystujący równoległy algorytm Welforda / Chana–Goluba–LeVeque’a do numerycznie stabilnego wyliczania liczebności, średniej oraz odchylenia standardowego populacji.
3. **Web Scraping (`BeautifulSoup4`):**
   - `citibike/scraper.py` – pobieranie i parsowanie tabel HTML z dzienną historią pogody dla Nowego Jorku za cały rok 2023 (365 dni, konwersja `°F -> °C`, `cale -> mm/cm`, klasyfikacja zjawisk) oraz parametrów systemu z tabeli infobox Wikipedii.
4. **Dwie bazy MongoDB z szyfrowaniem TLS i uwierzytelnianiem:**
   - **Lokalna baza MongoDB** – automatyczne generowanie lokalnego CA i certyfikatu X.509 (`openssl`), uruchamianie serwera z `--tlsMode requireTLS` oraz uwierzytelnianiem `SCRAM-SHA-256` (`--auth`).
   - **Chmura MongoDB Atlas (Free Tier M0)** – szyfrowane połączenie `mongodb+srv://` z uwierzytelnianiem użytkownika.
   - W bazach MongoDB przechowywane są **wyniki analizy, agregaty z MapReduce, metadane uruchomień oraz dane z Web Scrapingu** (z pełną idempotentnością `ReplaceOne` / `UpdateOne(..., upsert=True)`).
5. **Wizualizacja i analiza korelacji:**
   - Złączenie dziennych agregatów z Hadoop MapReduce z danymi pogodowymi z Web Scrapingu (współczynniki korelacji Pearsona, regresja liniowa), generowanie 6 wykresów `matplotlib`, raportu `wyniki.html` oraz gotowego połączenia dla **MongoDB Compass**.

## Wymagania systemowe
- Python 3.11+
- Java OpenJDK 17 (dla Apache Hadoop 3.4.3 – pobieranego i konfigurowanego automatycznie w `.runtime/hadoop`)
- MongoDB Community Server (`mongod` 6.0+ / 7.0+ / 8.0+) oraz `openssl`
- Konto w darmowej chmurze **MongoDB Atlas** (wpis `CITIBIKE_ATLAS_URI` w pliku `.env`)

## Szybki start (Linux)

```bash
bash setup.sh
# Uzupełnij CITIBIKE_ATLAS_URI w pliku .env, a następnie zweryfikuj środowisko:
./.venv/bin/python main.py doctor

# Przebieg demonstracyjny na próbce 100 000 wierszy (Scraping + HDFS + MapReduce + MongoDB + Wykresy):
./.venv/bin/python main.py demo

# Pełny przebieg produkcyjny na całym zbiorze 6,87 GB (35,08 mln przejazdów):
./.venv/bin/python main.py full
```

## Dostępne polecenia CLI (`main.py`)
```bash
./.venv/bin/python main.py doctor          # Sprawdzenie TLS/Auth MongoDB (lokalne + Atlas), HDFS/YARN i URI dla MongoDB Compass
./.venv/bin/python main.py download        # Pobranie archiwum rocznego ZIP
./.venv/bin/python main.py extract         # Rozpakowanie 40 plików CSV (6,87 GB)
./.venv/bin/python main.py scrape          # Idempotentny Web Scraping pogody NYC 2023 i danych systemowych do MongoDB
./.venv/bin/python main.py hdfs-upload     # Idempotentne przesłanie plików CSV do HDFS (/citibike/2023/raw)
./.venv/bin/python main.py mapreduce       # Uruchomienie Hadoop Streaming MapReduce na HDFS i zapis agregatów do MongoDB
./.venv/bin/python main.py sync-atlas      # Idempotentna synchronizacja wszystkich kolekcji do chmury MongoDB Atlas
./.venv/bin/python main.py analyze         # Wygenerowanie wykresów PNG oraz raportu HTML/JSON z bazy MongoDB
./.venv/bin/python main.py status          # Podsumowanie stanu HDFS, YARN i obu baz MongoDB
./.venv/bin/python main.py hadoop-stop     # Zatrzymanie lokalnych demonów klastra HDFS i YARN
./.venv/bin/python main.py package         # Zbudowanie archiwum oddaniowego output/projekt_citibike.zip
```

## Podgląd w MongoDB Compass oraz interfejsach Hadoop Web UI
- **HDFS NameNode UI:** `http://127.0.0.1:9870`
- **YARN ResourceManager UI:** `http://127.0.0.1:8088`
- **MongoDB Compass (baza lokalna z TLS):** uruchom `./.venv/bin/python main.py doctor` i skopiuj pole `local_compass_uri` (zawierające poświadczenia `SCRAM-SHA-256` oraz ścieżkę do certyfikatu `.runtime/tls/ca.pem`).

## Testy automatyczne
```bash
CITIBIKE_TEST_MONGO=1 ./.venv/bin/python -m unittest discover -s tests -v
```
