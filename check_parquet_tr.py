#!/usr/bin/env python3
"""
check_parquet_tr.py
Parquet shard'ını açar, satır sayısını ve ilk 10 text satırını ekrana basar.
"""

import pyarrow.parquet as pq
import sys

if len(sys.argv) < 2:
    print("Kullanım: python check_parquet_tr.py <parquet_dosyasi>")
    sys.exit(1)

path = sys.argv[1]
table = pq.read_table(path)

print("Toplam satır:", table.num_rows)
colnames = table.column_names
print("Kolonlar:", colnames)

if "text" in colnames:
    col = table["text"].to_pylist()
    print("\n--- İlk 1000 satır ---")
    for i, txt in enumerate(col[:1000], 1):
        snippet = txt.replace("\n", " ")[:300]
        print(f"{i:02d}: {snippet}")
else:
    print("⚠️ 'text' kolonu bulunamadı!")
