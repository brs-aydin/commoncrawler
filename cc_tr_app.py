#!/usr/bin/env python3
"""
cc_tr_app.py
Interactive app-like runner for building a Turkish corpus from Common Crawl WET files (no AWS, no HF).

- Asks user for:
    * Common Crawl snapshot (e.g., CC-MAIN-2025-33)
    * Total number of rows to collect
    * Email for the User-Agent string (recommended by Common Crawl etiquette)
- Streams WET files, filters Turkish via langid, writes Parquet shards until total rows reached.

Requirements:
    pip install requests warcio pyarrow langid

Usage:
    python cc_tr_app.py
"""

import sys
import os
import re
import gzip
import io
import time
import random
import hashlib
from pathlib import Path
from typing import List, Dict, Optional, Tuple

# Windows'ta (cp1252/cp1254 konsol veya dosyaya yönlendirme) Türkçe karakterlerde çökmesin
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

# Dependency checks with friendly hints
missing = []
try:
    import requests
except Exception:
    missing.append("requests")
try:
    from warcio.archiveiterator import ArchiveIterator
except Exception:
    missing.append("warcio")
try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except Exception:
    missing.append("pyarrow")
try:
    import langid
except Exception:
    missing.append("langid")

if missing:
    print("[!] Gerekli paketler eksik:", ", ".join(missing))
    print("    Kurulum için:")
    print("    python -m pip install " + " ".join(missing))
    sys.exit(1)

BASE = "https://data.commoncrawl.org/"
UA_TEMPLATE = "tr-dataset/1.0 (contact: {email})"
TIMEOUT = 60
RETRY = 4

DEFAULT_MIN_CHARS = 120
DEFAULT_DEDUP = "exact"  # options: "none", "exact"
DEFAULT_ROWS_PER_SHARD = 20000
DEFAULT_LOG_EVERY = 5000  # incelenen kayıt sayısı

def prompt_user() -> Tuple[str, int, str]:
    print("=== CommonCrawler Türkçe Korpus Uygulaması ===")
    while True:
        crawl = input("Hangi CC-MAIN sürümü? (ör: CC-MAIN-2025-33): ").strip()
        if re.fullmatch(r"CC-MAIN-\d{4}-\d{2}", crawl):
            break
        print("Lütfen 'CC-MAIN-YYYY-YY' biçiminde girin (örn: CC-MAIN-2025-33).")

    while True:
        total_rows_str = input("Toplam kaç satır almak istiyorsun? (örn: 100000): ").strip()
        try:
            total_rows = int(total_rows_str)
            if total_rows > 0:
                break
        except Exception:
            pass
        print("Pozitif bir tamsayı gir.")

    email = input("User-Agent için iletişim e-postan (örn: example@gmail.com): ").strip()
    if not email or "@" not in email:
        print("Uyarı: Geçerli bir e-posta verilmedi. Yine de devam ediyorum.")
        email = "example@gmail.com"

    return crawl, total_rows, email

def download_wet_manifest(crawl: str) -> List[str]:
    url = f"{BASE}crawl-data/{crawl}/wet.paths.gz"
    r = requests.get(url, timeout=TIMEOUT)
    r.raise_for_status()
    buf = io.BytesIO(r.content)
    with gzip.open(buf, "rt", encoding="utf-8") as f:
        paths = [ln.strip() for ln in f if ln.strip()]
    return [BASE + p for p in paths]

def stream_wet_records(wet_url: str, user_agent: str):
    headers = {"User-Agent": user_agent}
    for attempt in range(RETRY):
        try:
            r = requests.get(wet_url, headers=headers, stream=True, timeout=TIMEOUT)
            r.raise_for_status()
            for rec in ArchiveIterator(r.raw):
                if rec.rec_type != "conversion":
                    continue
                uri = rec.rec_headers.get_header("WARC-Target-URI") or ""
                payload = rec.content_stream().read()
                text = payload.decode("utf-8", errors="replace").strip()
                yield uri, text
            return
        except requests.RequestException as e:
            time.sleep(1.2 * (attempt + 1))
    return

def write_parquet(rows: List[Dict[str, str]], out_prefix: Path, file_idx: int) -> int:
    if not rows:
        return file_idx
    table = pa.Table.from_pylist(rows)
    out_path = out_prefix.parent / f"{out_prefix.name}_{file_idx:04d}.parquet"
    pq.write_table(table, out_path)
    print(f"[WRITE] {out_path}  (+{len(rows)} satır)")
    return file_idx + 1

def main():
    crawl, total_rows_target, email = prompt_user()

    out_prefix = f"out/{crawl}_tr/{crawl}_tr"
    rows_per_shard = DEFAULT_ROWS_PER_SHARD
    min_chars = DEFAULT_MIN_CHARS
    dedup = DEFAULT_DEDUP
    log_every = DEFAULT_LOG_EVERY
    ua = UA_TEMPLATE.format(email=email)

    print("\n--- Ayarlar ---")
    print(f"crawl           : {crawl}")
    print(f"hedef satır     : {total_rows_target}")
    print(f"out_prefix      : {out_prefix}")
    print(f"rows_per_shard  : {rows_per_shard}")
    print(f"min_chars       : {min_chars}")
    print(f"dedup           : {dedup}")
    print(f"user_agent      : {ua}")
    print(f"log_every       : {log_every}")
    print("----------------\n")

    Path(out_prefix).parent.mkdir(parents=True, exist_ok=True)

    seen = set()  # for exact dedup
    rows: List[Dict[str, str]] = []
    file_idx = 0
    kept = 0
    total_seen = 0

    try:
        wet_urls = download_wet_manifest(crawl)
    except Exception as e:
        print(f"[ERR] Manifest indirilemedi: {e}")
        sys.exit(1)

    print(f"[INFO] WET dosya sayısı: {len(wet_urls)}")
    start_time = time.time()

    for widx, wet_url in enumerate(wet_urls, 1):
        for uri, text in stream_wet_records(wet_url, ua):
            total_seen += 1
            if total_seen % log_every == 0:
                elapsed = time.time() - start_time
                print(f"[PROGRESS] wet_files={widx}/{len(wet_urls)} total={total_seen} kept={kept} "
                      f"shards={file_idx} time={elapsed:.0f}s")
            if not text or len(text) < min_chars:
                continue

            lang, conf = langid.classify(text[:4000])
            if lang != "tr":
                continue

            if dedup == "exact":
                h = hashlib.sha1(text.encode("utf-8")).hexdigest()
                if h in seen:
                    continue
                seen.add(h)

            rows.append({"url": uri, "text": text})
            kept += 1

            # write shard if full or target reached
            if len(rows) >= rows_per_shard or kept >= total_rows_target:
                file_idx = write_parquet(rows, Path(out_prefix), file_idx)
                rows = []
                if kept >= total_rows_target:
                    elapsed = time.time() - start_time
                    print(f"\n[DONE] shards={file_idx} kept={kept} total_seen={total_seen} time={elapsed:.1f}s")
                    return


        time.sleep(0.1 + random.random()*0.2)

    # If loop ends before reaching target, flush remaining rows
    if rows:
        file_idx = write_parquet(rows, Path(out_prefix), file_idx)

    elapsed = time.time() - start_time
    print(f"\n[END] (manifest bitti) shards={file_idx} kept={kept} total_seen={total_seen} time={elapsed:.1f}s")
    if kept < total_rows_target:
        print("[NOTE] Hedef satıra ulaşılmadı; parametreleri gevşetebilir veya daha uzun süre çalıştırabilirsin.")

if __name__ == "__main__":
    main()
