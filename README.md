# CommonCrawler — Common Crawl'dan Türkçe Metin Korpusu (Dataset) Oluşturma Aracı

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Apache Arrow](https://img.shields.io/badge/PyArrow-Parquet-D22128?logo=apache&logoColor=white)
![Common Crawl](https://img.shields.io/badge/Kaynak-Common%20Crawl-2A9D8F)
![Dil](https://img.shields.io/badge/Odak-T%C3%BCrk%C3%A7e%20NLP-E30A17)
![Lisans](https://img.shields.io/badge/Lisans-MIT-green)

**CommonCrawler**, [Common Crawl](https://commoncrawl.org/) web arşivindeki milyarlarca sayfa arasından **Türkçe olanları otomatik olarak bulan**, tekrarları silen ve sonucu **Parquet** formatında kaydeden açık kaynak bir Python aracıdır. WARC dosyalarını diske indirmez; düz metin içeren **WET** dosyalarını internet üzerinden **akış (stream)** olarak okur. AWS hesabı, Hugging Face hesabı veya büyük disk alanı gerektirmez.

Türkçe büyük dil modeli (LLM) ön-eğitimi, ince ayar (fine-tuning), embedding modeli eğitimi, RAG ve dilbilim araştırmaları için **kendi Türkçe web korpusunuzu** sıfırdan üretmenizi sağlar.

> 📌 Bu uygulama **Radius Teknoloji** tarafından geliştirilmiştir.

---

## İçindekiler

- [Ne işe yarar?](#ne-işe-yarar)
- [Ekran görüntüleri](#ekran-görüntüleri)
- [Nasıl çalışır?](#nasıl-çalışır)
- [Özellikler](#özellikler)
- [Kurulum](#kurulum)
- [Kullanım](#kullanım)
- [Çıktı formatı](#çıktı-formatı)
- [Çıktıyı kontrol etme](#çıktıyı-kontrol-etme)
- [Yapılandırma](#yapılandırma)
- [Performans: ne kadar sürer?](#performans-ne-kadar-sürer)
- [ParqClean ile temizleme](#parqclean-ile-temizleme)
- [Etik kullanım, telif ve KVKK](#etik-kullanım-telif-ve-kvkk)
- [Sınırlamalar](#sınırlamalar)
- [Sık sorulan sorular](#sık-sorulan-sorular)
- [English summary](#english-summary)
- [Lisans](#lisans)

---

## Ne işe yarar?

**Common Crawl**, 2008'den beri web'i düzenli olarak tarayan ve her ay milyarlarca sayfalık arşivi (snapshot) ücretsiz yayınlayan kâr amacı gütmeyen bir projedir. Ancak:

- Bir snapshot yüzlerce terabayttır; içindeki Türkçe sayfaların oranı yalnızca **%1 civarındadır**.
- Hazır Türkçe veri setleri (OSCAR, mC4, CulturaX vb.) belirli bir tarihte dondurulmuştur; güncel web verisine, kendi filtrelerinize veya kaynak URL'lere ihtiyacınız olduğunda yetersiz kalır.
- Tüm arşivi indirip işlemek ciddi altyapı (bulut, Spark kümesi, terabaytlarca disk) gerektirir.

CommonCrawler bu süreci **tek bir komuta** indirir: Hangi snapshot'tan kaç Türkçe sayfa istediğinizi söylersiniz, araç WET dosyalarını sırayla akış olarak okur, Türkçe sayfaları ayıklar ve hedef sayıya ulaşınca durur. Sonuçta elinizde her satırında **kaynak URL** ve **sayfanın düz metni** bulunan, doğrudan pandas, Hugging Face `datasets`, DuckDB veya Spark ile açılabilen Parquet dosyaları olur.

**Kimler için?**

- Türkçe LLM veya dil modeli eğiten araştırmacılar ve ML mühendisleri
- Güncel Türkçe web metnine ihtiyaç duyan NLP, arama ve RAG projeleri
- Türkçe dilbilim, sözlük, terim çıkarma veya içerik analizi yapan akademisyenler
- Hazır veri setlerine bağımlı kalmadan kendi korpusunu oluşturmak isteyen veri ekipleri

---

## Ekran görüntüleri

**1. Veri çekimi:** Snapshot, hedef satır sayısı ve iletişim e-postası sorulur; araç Türkçe sayfaları toplayıp Parquet shard'ı olarak yazar.

![CommonCrawler çalışırken: CC-MAIN-2025-30 snapshot'ından 300 Türkçe sayfa çekilmesi, ayarlar ve tamamlanma çıktısı](docs/screenshots/01-calisma.png)

**2. Çıktı kontrolü:** `check_parquet_tr.py` ile toplam satır sayısı, kolonlar ve metin önizlemesi görüntülenir.

![check_parquet_tr.py çıktısı: 300 satırlık Türkçe Parquet dosyasının kolonları ve ilk satırların önizlemesi](docs/screenshots/02-kontrol.png)

> Ekran görüntüleri gerçek bir çalıştırmadan alınmıştır. Görsellerdeki telefon numarası ve e-posta adresleri gizlilik için maskelenmiştir.

---

## Nasıl çalışır?

```mermaid
flowchart LR
    A[Snapshot seçimi<br/>ör. CC-MAIN-2025-30] --> B[wet.paths.gz<br/>manifest indirilir]
    B --> C[WET dosyası<br/>HTTP stream]
    C --> D{Metin ≥ 120<br/>karakter?}
    D -- hayır --> X[Atla]
    D -- evet --> E{langid:<br/>Türkçe mi?}
    E -- hayır --> X
    E -- evet --> F{SHA1 ile<br/>daha önce görüldü mü?}
    F -- evet --> X
    F -- hayır --> G[Satıra ekle<br/>url + text]
    G --> H{20.000 satır ya da<br/>hedefe ulaşıldı mı?}
    H -- evet --> I[(Parquet shard<br/>yaz)]
    H -- hayır --> C
```

Adım adım:

1. **Manifest:** `https://data.commoncrawl.org/crawl-data/<SNAPSHOT>/wet.paths.gz` indirilir. Bir snapshot'ta tipik olarak **100.000 civarında** WET dosyası bulunur.
2. **Akış okuma:** Her WET dosyası HTTP üzerinden akış olarak açılır ve `warcio` ile kayıt kayıt okunur. Dosya diske kaydedilmez. Ağ hatalarında 4 kez yeniden denenir.
3. **Kayıt seçimi:** Yalnızca `conversion` tipindeki (HTML'den çıkarılmış düz metin) kayıtlar işlenir; her kaydın `WARC-Target-URI` başlığı kaynak URL olarak alınır.
4. **Uzunluk filtresi:** 120 karakterden kısa metinler (boş sayfalar, yönlendirmeler, hata sayfaları) atlanır.
5. **Dil tespiti:** Metnin ilk 4.000 karakteri [`langid`](https://github.com/saffsd/langid.py) ile sınıflandırılır; yalnızca `tr` olarak etiketlenenler tutulur. `langid` saf Python'dur, derleme veya model indirme gerektirmez.
6. **Tekrar silme:** Metnin SHA1 özeti hesaplanır; aynı metin ikinci kez gelirse atlanır (birebir/exact dedup).
7. **Shard yazımı:** Her 20.000 satırda bir yeni Parquet dosyası yazılır. Hedef satır sayısına ulaşıldığında son shard yazılır ve program durur.
8. **Nezaket:** Her WET dosyası arasında 0,1–0,3 saniye beklenir ve isteklerde iletişim e-postası içeren bir `User-Agent` gönderilir.

---

## Özellikler

- 🌊 **Diske indirmeden akış:** WET dosyaları stream edilir; yalnızca seçilen Türkçe metinler diske yazılır.
- 🇹🇷 **Otomatik Türkçe tespiti:** `langid` ile, derleme gerektirmeyen dil sınıflandırması.
- ♻️ **Exact dedup:** SHA1 özetiyle birebir tekrar eden sayfaların elenmesi.
- 🔗 **Kaynak URL korunur:** Her satırda metnin geldiği sayfanın adresi bulunur; alan adı bazlı filtreleme ve atıf mümkündür.
- 📦 **Parquet shard'ları:** 20.000 satırlık dosyalar hâlinde, büyük veri araçlarıyla doğrudan uyumlu çıktı.
- 💬 **İnteraktif kullanım:** Komut satırı argümanı ezberlemeye gerek yok; araç gerekli bilgileri sorar ve doğrular.
- 🎯 **Hedef odaklı:** İstediğiniz satır sayısına ulaşınca durur; 1.000 satırlık deneme de 1 milyon satırlık korpus da aynı komutla.
- 🪶 **Hafif:** Yalnızca 4 Python paketi; AWS, Hugging Face hesabı, GPU veya Spark gerekmez.
- 🧪 **Kontrol aracı:** `check_parquet_tr.py` ile çıktıyı anında inceleme.

---

## Kurulum

**Gereksinimler:** Python 3.10 veya üzeri (3.12 önerilir) ve internet bağlantısı.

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

| Paket | Ne için? |
| --- | --- |
| `requests` | WET manifest'ini ve dosyalarını HTTP üzerinden akış olarak okumak |
| `warcio` | WARC/WET kayıtlarını ayrıştırmak |
| `pyarrow` | Parquet dosyalarını yazmak ve okumak |
| `langid` | Dil tespiti (Türkçe filtresi) |

Paketlerden biri eksikse araç çalışmaz ve eksik paketleri kurmak için gereken komutu ekrana yazar.

---

## Kullanım

```bash
python cc_tr_app.py
```

Araç sırasıyla üç şey sorar:

| Soru | Örnek | Açıklama |
| --- | --- | --- |
| CC-MAIN sürümü | `CC-MAIN-2025-30` | Common Crawl snapshot kimliği. `CC-MAIN-YYYY-WW` biçiminde olmalıdır. Güncel liste: [commoncrawl.org/get-started](https://commoncrawl.org/get-started) |
| Toplam satır | `100000` | Toplanacak Türkçe sayfa sayısı. Hedefe ulaşınca program durur. |
| E-posta | `ad@alanadi.com` | `User-Agent` başlığına eklenir; Common Crawl'ın önerdiği nezaket kuralıdır. Boş bırakılırsa `example@gmail.com` kullanılır. |

Örnek çalıştırma:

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

`total_seen` incelenen tüm web sayfası kaydını, `kept` tutulan Türkçe sayfa sayısını gösterir. `[PROGRESS]` satırları her 5.000 kayıtta bir basılır. Bu örnekte 23.738 sayfadan 300'ü Türkçe ve tekrarsızdı (≈ %1,3).

Program istenen sayıya ulaşmadan manifest biterse eldeki satırları yazar ve `[END]` mesajıyla durur.

---

## Çıktı formatı

Dosyalar, programı çalıştırdığınız dizine göre şu yapıda oluşur:

```text
out/
└── CC-MAIN-2025-30_tr/
    ├── CC-MAIN-2025-30_tr_0000.parquet   # 20.000 satır
    ├── CC-MAIN-2025-30_tr_0001.parquet   # 20.000 satır
    └── ...
```

| Kolon | Tip | Açıklama |
| --- | --- | --- |
| `url` | `string` | Sayfanın orijinal adresi (`WARC-Target-URI`) |
| `text` | `string` | Common Crawl'ın HTML'den çıkardığı düz metin (satır sonları korunur) |

Python'da okumak için:

```python
import pyarrow.parquet as pq
tablo = pq.read_table("out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr_0000.parquet")
print(tablo.num_rows, tablo.column_names)
```

Tüm shard'ları Hugging Face `datasets` ile tek veri seti olarak yüklemek için:

```python
from datasets import load_dataset
ds = load_dataset("parquet", data_files="out/CC-MAIN-2025-30_tr/*.parquet")["train"]
```

DuckDB ile alan adı bazlı hızlı analiz:

```sql
SELECT regexp_extract(url, '://([^/]+)', 1) AS alan_adi, count(*) AS sayfa
FROM 'out/CC-MAIN-2025-30_tr/*.parquet'
GROUP BY 1 ORDER BY 2 DESC LIMIT 20;
```

---

## Çıktıyı kontrol etme

```bash
python check_parquet_tr.py out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr_0000.parquet
```

Toplam satır sayısını, kolon adlarını ve ilk 1.000 satırın her birinden 300 karakterlik bir önizlemeyi yazdırır. Çıktı uzunsa bir dosyaya yönlendirebilirsiniz:

```bash
python check_parquet_tr.py out/CC-MAIN-2025-30_tr/CC-MAIN-2025-30_tr_0000.parquet > onizleme.txt
```

Çıktı her zaman UTF-8 olarak yazılır; Windows konsolunda veya dosyaya yönlendirmede Türkçe karakterler sorun çıkarmaz.

---

## Yapılandırma

Varsayılan değerler `cc_tr_app.py` dosyasının başındaki sabitlerle belirlenir ve ihtiyaca göre düzenlenebilir:

| Sabit | Varsayılan | Açıklama |
| --- | --- | --- |
| `DEFAULT_ROWS_PER_SHARD` | `20000` | Parquet dosyası başına satır sayısı |
| `DEFAULT_MIN_CHARS` | `120` | Bundan kısa metinler atlanır |
| `DEFAULT_DEDUP` | `"exact"` | `"exact"`: SHA1 ile tekrar silme, `"none"`: kapalı |
| `DEFAULT_LOG_EVERY` | `5000` | Her kaç incelenen kayıtta bir `[PROGRESS]` satırı basılacağı |
| `TIMEOUT` | `60` | HTTP istek zaman aşımı (saniye) |
| `RETRY` | `4` | Bir WET dosyası için yeniden deneme sayısı |

---

## Performans: ne kadar sürer?

Süre büyük ölçüde internet bağlantınıza ve `langid`'in hızına bağlıdır. Referans ölçüm (tek iş parçacığı, standart ofis bağlantısı, `CC-MAIN-2025-30`):

| Ölçüt | Değer |
| --- | --- |
| İncelenen sayfa | 23.738 |
| Tutulan Türkçe sayfa | 300 (≈ %1,3) |
| Süre | ≈ 50 saniye |
| Çıktı boyutu | ≈ 1,09 MB (300 satır, Parquet varsayılan sıkıştırma) |

Bu orana göre kabaca tahmin: **100.000 Türkçe sayfa** için birkaç milyon kaydın incelenmesi gerekir; bu da tek makinede **saatler** mertebesinde sürer. Büyük korpuslar için programı farklı snapshot'larla paralel çalıştırabilirsiniz (her snapshot kendi `out/<SNAPSHOT>_tr/` klasörüne yazar).

---

## ParqClean ile temizleme

Common Crawl metinleri menü, çerez uyarısı, telefon numarası gibi gürültüler içerir. Kardeş proje **[ParqClean](https://github.com/brs-aydin/parqclean)**, bu çıktıyı doğrudan girdi olarak alıp NFKC normalizasyonu, mojibake düzeltme, TC Kimlik No içeren satırları eleme, alfabe filtresi ve tekrar silme uygular.

```mermaid
flowchart LR
    CC[(Common Crawl)] --> RC[CommonCrawler]
    RC --> P1[(url, text<br/>Parquet shard'ları)]
    P1 --> PC[ParqClean]
    PC --> P2[(Temiz korpus<br/>Parquet / JSONL)]
    P2 --> M[LLM eğitimi / RAG]
```

Yukarıdaki 300 satırlık örnek çıktı ParqClean'den geçirildiğinde 298 satır kabul edildi; 1 satır base64 bloğu, 1 satır da alfabe dışı karakter oranı nedeniyle elendi.

---

## Etik kullanım, telif ve KVKK

- **Common Crawl kullanım koşulları:** Veriye erişim [Common Crawl Terms of Use](https://commoncrawl.org/terms-of-use) kapsamındadır. `User-Agent`'a gerçek bir iletişim adresi yazmanız ve aşırı paralel istekten kaçınmanız önerilir.
- **Telif hakkı:** Toplanan metinlerin telif hakları ilgili web sitelerine aittir. Veriyi yeniden dağıtmadan veya ticari bir modelde kullanmadan önce hukuki değerlendirme yapın.
- **Kişisel veriler (KVKK / GDPR):** Web metinleri telefon numarası, e-posta, adres ve TC Kimlik No gibi kişisel veriler içerebilir. Bu araç kişisel veri filtrelemesi **yapmaz**; eğitim öncesinde ParqClean gibi bir temizleme adımı kullanmanız önerilir.

---

## Sınırlamalar

- Tekrar silme **birebir** eşleşmeye dayanır ve yalnızca tek çalıştırma içinde geçerlidir; neredeyse aynı sayfaları (near-duplicate) veya farklı çalıştırmalar arasındaki tekrarları yakalamaz.
- Kaldığı yerden devam etme (resume) özelliği yoktur; program durdurulursa yeniden başlatıldığında manifest'in başından başlar.
- Tek iş parçacığıyla çalışır; WET dosyaları sırayla işlenir.
- Dil tespiti metnin ilk 4.000 karakterine bakar; çok dilli sayfalar yanlış sınıflandırılabilir.
- Çıktı metni Common Crawl'ın ham metin çıkarımıdır; menü, alt bilgi ve çerez uyarıları gibi şablon metinler temizlenmez.

---

## Sık sorulan sorular

**CommonCrawler nedir?**
Common Crawl web arşivinin WET dosyalarını akış olarak okuyup Türkçe sayfaları `langid` ile tespit eden, SHA1 ile tekrarları silen ve sonucu `url` + `text` kolonlu Parquet dosyalarına yazan açık kaynak bir Python aracıdır.

**Common Crawl verisini kullanmak için AWS hesabı gerekir mi?**
Hayır. Araç, Common Crawl'ın herkese açık HTTPS uç noktasını (`data.commoncrawl.org`) kullanır; AWS hesabı, S3 erişimi veya Hugging Face hesabı gerekmez.

**Hangi snapshot'ı seçmeliyim?**
En güncel veri için en yeni `CC-MAIN-YYYY-WW` snapshot'ını seçin. Liste [commoncrawl.org/get-started](https://commoncrawl.org/get-started) adresinde yayınlanır. Farklı snapshot'lar farklı zamanlarda taranmış sayfalar içerir; daha büyük ve çeşitli bir korpus için birden fazla snapshot kullanabilirsiniz.

**Common Crawl'daki Türkçe içerik oranı nedir?**
Bizim ölçümümüzde incelenen sayfaların yaklaşık %1,3'ü Türkçe ve tekrarsızdı. Oran snapshot'a göre değişebilir.

**Ne kadar disk alanı gerekir?**
Yalnızca seçilen Türkçe metinler diske yazılır. Ölçümümüzde 300 sayfa yaklaşık 1 MB yer kapladı; 100.000 sayfa için birkaç yüz MB yeterlidir.

**Başka diller için kullanılabilir mi?**
Evet. `cc_tr_app.py` içindeki `if lang != "tr":` satırında dil kodunu (`en`, `de`, `ar`, `az` vb.) değiştirmeniz yeterlidir.

**Bu veri doğrudan LLM eğitiminde kullanılabilir mi?**
Ham Common Crawl metni gürültülüdür. Eğitimden önce kalite filtreleme, kişisel veri temizliği ve gerekirse near-duplicate temizliği yapılması önerilir. Bunun için ParqClean'i kullanabilirsiniz.

---

## English summary

**CommonCrawler** is a lightweight, interactive Python tool that builds a **Turkish text corpus from Common Crawl**. It downloads a snapshot's `wet.paths.gz` manifest, **streams WET files over HTTPS** (no WARC download, no AWS/S3, no Hugging Face account), keeps `conversion` records longer than 120 characters, detects Turkish with `langid`, removes exact duplicates via SHA1, and writes **Parquet shards** (20,000 rows each) with `url` and `text` columns until the requested row count is reached. In a reference run on `CC-MAIN-2025-30`, it scanned 23,738 pages and kept 300 Turkish pages (~1.3%) in about 50 seconds. Pair it with **[ParqClean](https://github.com/brs-aydin/parqclean)** for normalization, PII (Turkish national ID) filtering and quality filtering before LLM training. Works for other languages by changing a single language code.

```bash
pip install -r requirements.txt
python cc_tr_app.py
```

---

## Proje yapısı

```text
commoncrawler/
├── cc_tr_app.py          # Ana uygulama: interaktif Türkçe veri çekme
├── check_parquet_tr.py   # Parquet çıktısını hızlı kontrol
├── requirements.txt      # Bağımlılıklar
├── docs/screenshots/     # README ekran görüntüleri
├── .gitignore            # out/ ve *.parquet git'e eklenmez
├── LICENSE               # MIT lisansı
└── README.md
```

---

## Lisans

[MIT](LICENSE) lisansı ile dağıtılır. Ticari kullanım dahil serbestçe kullanabilir, değiştirebilir ve dağıtabilirsiniz; tek koşul lisans ve telif bildiriminin korunmasıdır. Toplanan web metinlerinin telif hakları bu lisansın kapsamında değildir; bkz. [Etik kullanım, telif ve KVKK](#etik-kullanım-telif-ve-kvkk).

---

**Anahtar kelimeler:** Common Crawl Türkçe, Türkçe korpus, Türkçe veri seti, Türkçe dataset oluşturma, Türkçe LLM eğitim verisi, web crawling, WET dosyası, Parquet, dil tespiti, langid, NLP veri hazırlama, Turkish corpus, Turkish dataset, Common Crawl Turkish, LLM pretraining data.

Geliştiren: **Radius Teknoloji** · Barış Aydın
