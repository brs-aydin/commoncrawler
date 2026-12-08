# CommonCrawler: Build a Turkish Text Corpus from Common Crawl

**English** | [Türkçe](README.tr.md)

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Apache Arrow](https://img.shields.io/badge/PyArrow-Parquet-D22128?logo=apache&logoColor=white)
![Common Crawl](https://img.shields.io/badge/Source-Common%20Crawl-2A9D8F)
![Language](https://img.shields.io/badge/Focus-Turkish%20NLP-E30A17)
![License](https://img.shields.io/badge/License-MIT-green)

**CommonCrawler** is an open-source Python tool that **finds Turkish pages** among the billions of pages in the [Common Crawl](https://commoncrawl.org/) web archive, removes duplicates, and saves the result as **Parquet**. It never downloads WARC files to disk: it **streams** the plain-text **WET** files over HTTPS. No AWS account, no Hugging Face account and no large disk are required.

Use it to build **your own Turkish web corpus** from scratch for LLM pre-training, fine-tuning, embedding model training, RAG and linguistic research.

> 📌 Developed by **Radius Teknoloji**.

---

## Table of contents

- [Why?](#why)
- [Screenshots](#screenshots)
- [How it works](#how-it-works)
- [Features](#features)
- [Installation](#installation)
- [Usage](#usage)
- [Output format](#output-format)
- [Inspecting the output](#inspecting-the-output)
- [Configuration](#configuration)
- [Performance](#performance)
- [Cleaning with ParqClean](#cleaning-with-parqclean)
- [Responsible use, copyright and privacy](#responsible-use-copyright-and-privacy)
- [Limitations](#limitations)
- [FAQ](#faq)
- [License](#license)

---

## Why?

**Common Crawl** is a non-profit that has crawled the web since 2008 and publishes regular snapshots of billions of pages for free. However:

- A single snapshot is hundreds of terabytes, and only **around 1%** of it is Turkish.
- Ready-made Turkish datasets (OSCAR, mC4, CulturaX, …) are frozen at a point in time. They fall short when you need fresh web data, your own filters, or source URLs.
- Downloading and processing a full snapshot requires serious infrastructure (cloud, a Spark cluster, terabytes of disk).

CommonCrawler reduces this to **a single command**: you choose a snapshot and how many Turkish pages you want; the tool streams WET files one by one, keeps the Turkish pages and stops when the target is reached. You end up with Parquet files where every row holds the **source URL** and the **page's plain text**, ready for pandas, Hugging Face `datasets`, DuckDB or Spark.

**Who is it for?**

- Researchers and ML engineers training Turkish LLMs or language models
- NLP, search and RAG projects that need up-to-date Turkish web text
- Academics working on Turkish linguistics, lexicography, terminology extraction or content analysis
- Data teams that want their own corpus instead of depending on frozen datasets

---

## Screenshots

**1. Collecting data:** the tool asks for the snapshot, the target row count and a contact e-mail, then writes Turkish pages as Parquet shards.

![CommonCrawler collecting 300 Turkish pages from the CC-MAIN-2025-30 snapshot: settings, progress and completion output](docs/screenshots/01-calisma.png)

**2. Inspecting the output:** `check_parquet_tr.py` prints the row count, columns and a text preview.

![check_parquet_tr.py output: columns and preview of the first rows of a 300-row Turkish Parquet file](docs/screenshots/02-kontrol.png)

> Screenshots are from real runs. Phone numbers and e-mail addresses are masked for privacy. The interactive prompts are in Turkish; see [Usage](#usage) for an English explanation of each prompt.

---

## How it works

```mermaid
flowchart LR
    A[Pick a snapshot<br/>e.g. CC-MAIN-2025-30] --> B[Download<br/>wet.paths.gz manifest]
    B --> C[Stream WET file<br/>over HTTP]
    C --> D{Text ≥ 120<br/>chars?}
    D -- no --> X[Skip]
    D -- yes --> E{langid:<br/>Turkish?}
    E -- no --> X
    E -- yes --> F{SHA1 already<br/>seen?}
    F -- yes --> X
    F -- no --> G[Add row<br/>url + text]
    G --> H{20,000 rows or<br/>target reached?}
    H -- yes --> I[(Write Parquet<br/>shard)]
    H -- no --> C
```

Step by step:

1. **Manifest:** downloads `https://data.commoncrawl.org/crawl-data/<SNAPSHOT>/wet.paths.gz`. A snapshot typically contains **about 100,000** WET files.
2. **Streaming:** each WET file is opened as an HTTP stream and parsed record by record with `warcio`. Nothing is saved to disk. Network errors are retried 4 times.
3. **Record selection:** only `conversion` records (plain text extracted from HTML) are processed; the `WARC-Target-URI` header becomes the source URL.
4. **Length filter:** texts shorter than 120 characters (empty pages, redirects, error pages) are skipped.
5. **Language detection:** the first 4,000 characters are classified with [`langid`](https://github.com/saffsd/langid.py); only pages labelled `tr` are kept. `langid` is pure Python, so there is nothing to compile or download.
6. **Deduplication:** a SHA1 hash of the text is computed; if the same text appears again it is skipped (exact dedup).
7. **Sharding:** a new Parquet file is written every 20,000 rows. When the target is reached, the last shard is written and the program exits.
8. **Politeness:** waits 0.1–0.3 s between WET files and sends a `User-Agent` that includes your contact e-mail.

---

## Features

- 🌊 **Streaming, no downloads:** WET files are streamed; only the selected Turkish text is written to disk.
- 🇹🇷 **Automatic Turkish detection:** language classification with `langid`, nothing to compile.
- ♻️ **Exact dedup:** identical pages are removed via SHA1 hashes.
- 🔗 **Source URLs kept:** every row carries the page URL, enabling per-domain filtering and attribution.
- 📦 **Parquet shards:** 20,000-row files that work directly with big-data tooling.
- 💬 **Interactive:** no CLI flags to remember; the tool asks for what it needs and validates it.
- 🎯 **Target-driven:** stops at the requested row count; the same command works for a 1,000-row test or a 1M-row corpus.
- 🪶 **Lightweight:** just 4 Python packages; no AWS, Hugging Face account, GPU or Spark.
- 🧪 **Inspection tool:** `check_parquet_tr.py` for a quick look at the output.

---

## Installation

**Requirements:** Python 3.10+ (3.12 recommended) and an internet connection.

```bash
git clone https://github.com/brs-aydin/commoncrawler.git
cd commoncrawler

python -m venv .venv
# Windows:
.venv\Scripts\activate
# Linux / macOS:
source .venv/bin/activate

pip install -r requirements.txt
```

| Package | Purpose |
| --- | --- |
| `requests` | Streams the WET manifest and files over HTTP |
| `warcio` | Parses WARC/WET records |
| `pyarrow` | Writes and reads Parquet |
| `langid` | Language detection (Turkish filter) |

If a package is missing, the tool exits and prints the exact install command.

---

## Usage

```bash
python cc_tr_app.py
```

The tool asks three questions (prompts are in Turkish):

| Prompt | Meaning | Example | Notes |
| --- | --- | --- | --- |
| `Hangi CC-MAIN sürümü?` | Which snapshot? | `CC-MAIN-2025-30` | Must match `CC-MAIN-YYYY-WW`. Current list: [commoncrawl.org/get-started](https://commoncrawl.org/get-started) |
| `Toplam kaç satır almak istiyorsun?` | How many rows? | `100000` | Number of Turkish pages to collect. The program stops when reached. |
| `User-Agent için iletişim e-postan` | Contact e-mail | `you@example.com` | Added to the `User-Agent` header, as Common Crawl recommends. Defaults to `example@gmail.com` if left empty. |

Example run:

```text
=== CommonCrawler Türkçe Korpus Uygulaması ===
Hangi CC-MAIN sürümü? (ör: CC-MAIN-2025-33): CC-MAIN-2025-30
Toplam kaç satır almak istiyorsun? (örn: 100000): 300
User-Agent için iletişim e-postan (örn: example@gmail.com): example@gmail.com

--- Ayarlar ---
crawl           : CC-MAIN-2025-30
hedef satır     : 300
out_prefix      : out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr
rows_per_shard  : 20000
min_chars       : 120
dedup           : exact
user_agent      : tr-dataset/1.0 (contact: example@gmail.com)
log_every       : 5000
----------------

[INFO] WET dosya sayısı: 100000
[PROGRESS] wet_files=1/100000 total=5000 kept=50 shards=0 time=10s
[PROGRESS] wet_files=1/100000 total=10000 kept=125 shards=0 time=20s
[PROGRESS] wet_files=1/100000 total=15000 kept=172 shards=0 time=31s
[PROGRESS] wet_files=1/100000 total=20000 kept=252 shards=0 time=41s
[WRITE] out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr_0000.parquet  (+300 satır)

[DONE] shards=1 kept=300 total_seen=23738 time=49.5s
```

`total_seen` is the number of web page records inspected and `kept` is the number of Turkish pages saved. A `[PROGRESS]` line is printed every 5,000 records. In this run, 300 of 23,738 pages were Turkish and unique (≈ 1.3%).

If the manifest runs out before the target is reached, the remaining rows are written and the program stops with an `[END]` message.

---

## Output format

Files are created relative to the directory you run the program from:

```text
out/
└── CC-MAIN-2025-30_tr/
    ├── CC-MAIN-2025-30_tr_0000.parquet   # 20,000 rows
    ├── CC-MAIN-2025-30_tr_0001.parquet   # 20,000 rows
    └── ...
```

| Column | Type | Description |
| --- | --- | --- |
| `url` | `string` | Original page URL (`WARC-Target-URI`) |
| `text` | `string` | Plain text extracted from HTML by Common Crawl (line breaks preserved) |

Read it in Python:

```python
import pyarrow.parquet as pq
table = pq.read_table("out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr_0000.parquet")
print(table.num_rows, table.column_names)
```

Load all shards as one Hugging Face dataset:

```python
from datasets import load_dataset
ds = load_dataset("parquet", data_files="out/CC-MAIN-2025-30_tr/*.parquet")["train"]
```

Quick per-domain analysis with DuckDB:

```sql
SELECT regexp_extract(url, '://([^/]+)', 1) AS domain, count(*) AS pages
FROM 'out/CC-MAIN-2025-30_tr/*.parquet'
GROUP BY 1 ORDER BY 2 DESC LIMIT 20;
```

---

## Inspecting the output

```bash
python check_parquet_tr.py out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr_0000.parquet
```

Prints the row count, column names and a 300-character preview of each of the first 1,000 rows. Redirect to a file for long outputs:

```bash
python check_parquet_tr.py out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr_0000.parquet > preview.txt
```

Output is always written as UTF-8, so Turkish characters work in the Windows console and when redirecting to a file.

---

## Configuration

Defaults are constants at the top of `cc_tr_app.py`:

| Constant | Default | Description |
| --- | --- | --- |
| `DEFAULT_ROWS_PER_SHARD` | `20000` | Rows per Parquet file |
| `DEFAULT_MIN_CHARS` | `120` | Shorter texts are skipped |
| `DEFAULT_DEDUP` | `"exact"` | `"exact"`: SHA1 dedup, `"none"`: disabled |
| `DEFAULT_LOG_EVERY` | `5000` | Print a `[PROGRESS]` line every N inspected records |
| `TIMEOUT` | `60` | HTTP request timeout (seconds) |
| `RETRY` | `4` | Retries per WET file |

---

## Performance

Run time depends mostly on your connection and `langid` speed. Reference run (single thread, regular office connection, `CC-MAIN-2025-30`):

| Metric | Value |
| --- | --- |
| Pages inspected | 23,738 |
| Turkish pages kept | 300 (≈ 1.3%) |
| Time | ≈ 50 seconds |
| Output size | ≈ 1.09 MB (300 rows, default Parquet compression) |

Rough estimate: **100,000 Turkish pages** require inspecting several million records, i.e. **hours** on a single machine. For large corpora, run several instances on different snapshots in parallel (each writes to its own `out/<SNAPSHOT>_tr/` folder).

---

## Cleaning with ParqClean

Common Crawl text contains noise such as menus, cookie banners and phone numbers. The companion project **[ParqClean](https://github.com/brs-aydin/parqclean)** takes this output directly and applies NFKC normalization, mojibake repair, removal of rows containing Turkish national ID numbers, an alphabet filter and deduplication.

```mermaid
flowchart LR
    CC[(Common Crawl)] --> RC[CommonCrawler]
    RC --> P1[(url, text<br/>Parquet shards)]
    P1 --> PC[ParqClean]
    PC --> P2[(Clean corpus<br/>Parquet / JSONL)]
    P2 --> M[LLM training / RAG]
```

When the 300-row sample above was passed through ParqClean, 298 rows were kept; 1 was dropped for a base64 blob and 1 for its out-of-alphabet character ratio.

---

## Responsible use, copyright and privacy

- **Common Crawl terms:** access is governed by the [Common Crawl Terms of Use](https://commoncrawl.org/terms-of-use). Use a real contact address in the `User-Agent` and avoid excessive parallel requests.
- **Copyright:** the collected texts belong to their respective websites. Get legal advice before redistributing the data or using it in a commercial model.
- **Personal data (GDPR / KVKK):** web text may contain phone numbers, e-mail addresses, postal addresses and national ID numbers. This tool does **not** filter personal data; use a cleaning step such as ParqClean before training.

---

## Limitations

- Deduplication is **exact** and only within a single run; it does not catch near-duplicates or duplicates across runs.
- No resume: if stopped, the program starts again from the beginning of the manifest.
- Single-threaded; WET files are processed sequentially.
- Language detection only looks at the first 4,000 characters; multilingual pages may be misclassified.
- Output text is Common Crawl's raw extraction; boilerplate such as menus, footers and cookie banners is not removed.

---

## FAQ

**What is CommonCrawler?**
An open-source Python tool that streams Common Crawl WET files, detects Turkish pages with `langid`, removes exact duplicates with SHA1 and writes the result to Parquet files with `url` and `text` columns.

**Do I need an AWS account to use Common Crawl data?**
No. The tool uses Common Crawl's public HTTPS endpoint (`data.commoncrawl.org`); no AWS account, S3 access or Hugging Face account is needed.

**Which snapshot should I pick?**
Pick the newest `CC-MAIN-YYYY-WW` snapshot for the freshest data; the list is published at [commoncrawl.org/get-started](https://commoncrawl.org/get-started). Different snapshots contain pages crawled at different times, so combining several gives a larger, more diverse corpus.

**How much of Common Crawl is Turkish?**
In our measurement, about 1.3% of inspected pages were Turkish and unique. The ratio varies by snapshot.

**How much disk space do I need?**
Only the selected Turkish text is written. In our run 300 pages took about 1 MB; a few hundred MB is enough for 100,000 pages.

**Can I use it for other languages?**
Yes. Change the language code in the `if lang != "tr":` line of `cc_tr_app.py` (e.g. `en`, `de`, `ar`, `az`).

**Can I train an LLM on this data directly?**
Raw Common Crawl text is noisy. Apply quality filtering, personal-data removal and, ideally, near-duplicate removal first. ParqClean covers the first two.

---

## Project structure

```text
commoncrawler/
├── cc_tr_app.py          # Main app: interactive Turkish data collection
├── check_parquet_tr.py   # Quick Parquet inspection
├── requirements.txt      # Dependencies
├── docs/screenshots/     # README screenshots
├── .gitignore            # Keeps out/ and *.parquet out of git
├── LICENSE               # MIT license
├── README.md             # English documentation
└── README.tr.md          # Turkish documentation
```

---

## License

Released under the [MIT](LICENSE) license. You can use, modify and distribute it freely, including commercially, as long as the license and copyright notice are kept. The copyright of collected web content is not covered by this license; see [Responsible use, copyright and privacy](#responsible-use-copyright-and-privacy).

---

**Keywords:** Common Crawl Turkish, Turkish corpus, Turkish dataset, Turkish LLM training data, web crawling, WET files, Parquet, language detection, langid, NLP data preparation, LLM pretraining data, Türkçe korpus, Türkçe veri seti.

Built by **Barış Aydın** · Radius Teknoloji
