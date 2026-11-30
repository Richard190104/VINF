# VINF: vyhľadávač futbalových hráčov a klubov (soccerway.com + Wikipédia)

Crawler soccerway.com, regex extrakcia, spracovanie Wikipédie cez Apache Spark, join a vyhľadávanie v PyLucene.
Spark aj Lucene bežia v Dockeri, netreba inštalovať Javu, Spark ani PyLucene.

## Požiadavky

- Docker (Docker Desktop na Windows a macOS)
- Python 3 len na crawl: `pip install -r requirements.txt`
- Wikipedia dump `enwiki-latest-pages-articles-multistream.xml.bz2` z https://dumps.wikimedia.org/enwiki/latest/ (nerozbaľovať). Daj ho do priečinka `dump/` v projekte, alebo nastav cestu k jeho priečinku:
  - PowerShell: `$env:WIKI_DIR = "C:\Users\<meno>\Downloads"`
  - Linux, macOS: `export WIKI_DIR=~/Downloads`

## Spustenie

Všetko sa spúšťa z koreňa projektu. Dáta vznikajú postupne v priečinku `data/`.

| # | Krok | Príkaz | Výstup |
|---|---|---|---|
| 1 | crawl soccerway.com | `python src/crawler.py --max-pages 5000` | `data/raw/`, `data/metadata.tsv` |
| 2 | regex extrakcia | `docker compose run --rm lucene src/extractor.py` | `data/extracted/` |
| 3 | vlastný TF-IDF index | `docker compose run --rm lucene src/indexer.py build` | `data/index_tfidf/` |
| 4 | extrakcia cez Spark | `docker compose run --rm spark src/spark_extract.py` | `data/html.parquet/`, `data/crawl/` |
| 5 | wiki dump cez Spark | `docker compose run --rm spark src/spark_wiki.py --memory 6g` | `data/wiki/` |
| 6 | join crawl x wiki | `docker compose run --rm spark src/spark_join.py` | `data/join/` |
| 7 | Lucene index | `docker compose run --rm lucene src/lucene_search.py build` | `data/index_lucene/` |
| 8 | vyhľadávanie | `docker compose run --rm lucene src/lucene_search.py search "goalkeeper height>=195"` | výsledky |
| 9 | porovnanie a evaluácia | `docker compose run --rm lucene src/lucene_search.py compare "mesi~"`, `... evaluate --details` | starý index vs. Lucene |

`spark` je image `apache/spark` (Spark 3.5.3, Java 17, Python 3.10), `lucene` je `coady/pylucene`. Oba sú v `docker-compose.yml`.

Wiki dump (krok 5) potrebuje veľa pamäte. Docker Desktop na Windows dostane predvolene polovicu RAM. Ak krok spadne na pamäť, zvýš limit v `%UserProfile%\.wslconfig` (`[wsl2]`, `memory=12GB`) a reštartuj Docker.

## Kód

| Súbor | Čo robí |
|---|---|
| `src/crawler.py` | crawler soccerway.com (robots.txt, pauzy 1,5 až 3 s) |
| `src/extractor.py` | regexy na HTML stránky hráčov a klubov |
| `src/indexer.py` | vlastný invertovaný index, TF-IDF (2 metódy idf), filtre |
| `src/token_stats.py` | počet tokenov stiahnutých stránok (tiktoken) |
| `src/spark_extract.py` | zbalí HTML do parquetu, Spark extrakcia cez `extractor.py`, porovnanie s `data/extracted` |
| `src/spark_wiki.py` | regexy na wikitext, Spark spracovanie wiki dumpu |
| `src/spark_join.py` | join hráčov a klubov s wiki, štatistika a report |
| `src/common.py` | spustenie Sparku, zápis TSV, normalizácia mien |
| `src/lucene_search.py` | PyLucene index, vyhľadávanie, porovnanie so starým indexom, evaluácia |
