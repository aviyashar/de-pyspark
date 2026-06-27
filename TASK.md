# 🚗 משימת PySpark – ניתוח צי הרכב בישראל

> **משך משוער:** 5–6 שעות &nbsp;|&nbsp; **רמה:** Intermediate &nbsp;|&nbsp; **טכנולוגיות:** Python 3.10+ · PySpark 3.5+
>
> **ארכיטקטורה:** Medallion (Bronze → Silver → Gold) &nbsp;|&nbsp; **סוג פייפליין:** Batch

---

## 📖 רקע ומטרה

קיבלת ארבעה קבצי **CSV ציבוריים** של משרד התחבורה הישראלי (data.gov.il) המתארים את צי הרכב בישראל.

**המטרה:** לבנות פייפליין Batch באמצעות PySpark שמיישם את ארכיטקטורת ה-Medallion (Bronze → Silver → Gold), מנקה ומעשיר את הנתונים, מצרף מקורות שונים בעזרת `join`, מבצע אופטימיזציות (`broadcast`, `coalesce`, `cache`, `partitionBy`) ומפיק טבלאות עסקיות (Gold) לקבלת תובנות.

---

## 📂 מקורות הנתונים

הקבצים יושבים תחת `data/raw/` ובמקור הגיעו מ-data.gov.il:

| Logical name | קובץ | שורות | גודל | תיאור |
|:---|:---|---:|---:|:---|
| `active_vehicles` | `active_vehicles.csv` | ~4.1M | 872 MB | רכבים פעילים – מספר רישוי, יצרן, דגם, סוג דלק, צבע, שנת ייצור |
| `vehicle_models` | `vehicle_models.csv` | ~100K | 8.7 MB | טבלת ממדים של דגמי רכב + ארץ ייצור |
| `off_road_vehicles` | `off_road_vehicles.csv` | ~1.2M | 320 MB | רכבים שירדו מהכביש (`bitul_dt`) |
| `disabled_tags` | `disabled_tags.csv` | ~690K | 15 MB | תגי נכה ותו חניה |

### 🗂️ קבצי Reference

**שלושה קבצים קטנים** למטרות `broadcast join`:

| קובץ Reference | תיאור |
|:---|:---|
| `manufacturer_country.csv` | מיפוי `tozeret_cd` → מדינה, יבשת, האם יצרן פרימיום |
| `fuel_prices_monthly.csv` | מחיר דלק חודשי בש"ח/ליטר לפי סוג דלק |
| `color_groups.csv` | קיבוץ צבעי רכב לקטגוריות (light / dark / colored) |

---

## ✅ דרישות טכניות חובה

הפתרון שלך **חייב** להדגים את כל הבאים:

| ✓ | דרישה |
|:--:|:---|
| ☐ | Medallion architecture עם 3 שכבות פיזיות (`bronze`, `silver`, `gold`) שנכתבות לדיסק כ-Parquet |
| ☐ | Schema מפורש (DDL או `StructType`) בטעינת Bronze – **ללא `inferSchema`** |
| ☐ | לפחות **3 `join`-ים** בין מקורות שונים |
| ☐ | לפחות **2 `broadcast join`-ים** (`F.broadcast(...)`) על טבלאות Reference קטנות |
| ☐ | לפחות **2 UDF-ים** (User Defined Functions) עם type hints וטיפול ב-NULL |
| ☐ | לפחות **2 Window functions** (`Window.partitionBy(...).orderBy(...)`) |
| ☐ | שימוש ב-`coalesce` ו/או `repartition` לפני כתיבה |
| ☐ | `partitionBy` בכתיבת ה-Gold לפחות בטבלה אחת |
| ☐ | `cache()` / `persist()` על DataFrame שמשתמשים בו יותר מפעם אחת |
| ☐ | קוד מסודר במודולים נפרדים לפי שכבה (`src/bronze/`, `src/silver/`, `src/gold/`) |
| ☐ | Orchestrator יחיד (`src/pipeline.py`) שמריץ end-to-end עם דגלים `--layer bronze\|silver\|gold\|all` |
| ☐ | לוגינג בסיסי (`logging` של Python) לכל שלב |

---

## 🪜 חלוקה לפאזות

### 🔧 Phase 0 — Setup *(15 דק')*

1. צור virtualenv:
   ```bash
   python -m venv .venv && source .venv/bin/activate
   ```
2. התקן תלויות:
   ```bash
   pip install -r requirements.txt
   ```
3. ודא שהקבצים נמצאים תחת `data/raw/` (symlinks או קבצים פיזיים).
4. הרץ smoke test:
   ```bash
   python -c "from pyspark.sql import SparkSession; \
              SparkSession.builder.getOrCreate() \
              .createDataFrame([(1,)],['x']).show()"
   ```

> 🎯 **Deliverable:** סביבה עובדת, `pip list` מראה את PySpark.

---

### 🔍 Phase 1 — אקספלורציה *(45 דק')*

**מטרה:** להבין את הנתונים לפני כתיבת קוד פייפליין.

1. תחת `notebooks/exploration.py` (או `.ipynb`) טען את הקובץ הקטן ביותר (`vehicle_models`) ולמד את העמודות.
2. עבור על שלושת קבצי ה-RAW הראשיים ותעד:
   - מפריד (`|`)
   - **קידוד** (חלקם `ISO-8859`/`Windows-1255`, חלקם UTF-8 – בדוק עם `file`)
   - מספר עמודות, שורות, נתונים חסרים
   - האם המפתח `mispar_rechev` (מספר רישוי) ייחודי?
3. רשום ב-`notebooks/data_dictionary.md` (אתה יוצר אותו) טבלה: *עמודה → סוג צפוי → תיאור עסקי*.

> 🎯 **Deliverable:** `data_dictionary.md` + DataFrame אחד מודפס ב-`exploration.py` עם 5 שורות מכל מקור.

---

### 🥉 Phase 2 — Bronze Layer *(1 שעה)*

**מטרה:** לקרוא RAW As-Is, להוסיף מטא-דאטה של ingestion ולשמור כ-Parquet.

עבור **כל אחד** מ-4 המקורות:

1. **הגדר Schema מפורש** (`StructType` או DDL string) — ללא `inferSchema`.
2. **קרא** עם:
   - `delimiter="|"`
   - `header=True`
   - `quote='"'`
   - `encoding` נכון לקובץ
   - `mode="PERMISSIVE"` + עמודת `_corrupt_record`
3. **הוסף עמודות מטא:**
   - `_ingest_ts` (timestamp עכשווי)
   - `_source_file` (`input_file_name()`)
   - `_ingest_date` (תאריך עכשווי, לפרטיציה)
4. **כתוב כ-Parquet** ל-`data/bronze/<dataset_name>/`, partitioned by `_ingest_date`.
5. שמור **snappy compression**.

> **Modules:** `src/bronze/ingest_active.py`, `ingest_models.py`, `ingest_offroad.py`, `ingest_disabled_tags.py`.
>
> 🎯 **Deliverable:** 4 תיקיות Parquet תחת `data/bronze/`, כל אחת עם ספירה ≈ מספר השורות ב-RAW.

---

### 🥈 Phase 3 — Silver Layer *(1.5 שעות)*

**מטרה:** ניקוי, איכות נתונים, התאמת טיפוסים, dedup, ראשית העשרה.

עבור כל מקור:

#### 🔢 טיפוסים

- `mispar_rechev` → string מנורמל (padding ב-0 שמאלי ל-8 ספרות)
- תאריכים (`mivchan_acharon_dt`, `tokef_dt`, `bitul_dt`, `moed_aliya_lakvish`, `TAARICH HAFAKAT TAG`) → `DateType`. שים לב לפורמטים שונים (`yyyy-MM-dd`, `yyyyMMdd`)
- `shnat_yitzur` → `IntegerType`
- שדות מספריים (`mishkal_kolel`) → `IntegerType` עם טיפול ב-NULL

#### 🧹 ניקוי טקסט עברי

- `trim()` על כל שדות string
- החלפת מחרוזות ריקות ב-NULL
- **UDF** שמנרמל סוג דלק (`normalize_fuel_type`): מאחד `"היברידי"`, `"היבריד"`, `"hybrid"` → `"HYBRID"`; `"חשמל"`/`"חשמלי"` → `"ELECTRIC"`; וכו'.

#### ♻️ Dedup

השאר רק את ה-record החדש ביותר לכל `mispar_rechev` ב-`active_vehicles` בעזרת **Window function**:
```python
row_number() over partition by mispar_rechev order by _ingest_ts desc
```

#### 🚧 איכות נתונים – Quarantine

שורות עם `mispar_rechev` ריק, `shnat_yitzur` מחוץ ל-`[1950, year(today)+1]`, או `_corrupt_record` — נכתבות ל-`data/silver/_quarantine/<dataset>/` (לא נזרקות לפח).

#### 🔗 Enrichment ראשוני (`enrich_vehicles.py`)

- הצטרף את `active_vehicles` ל-`vehicle_models` ב-`(tozeret_cd, degem_cd)` — **regular join** (טבלת הדגמים גדולה מדי ל-broadcast: ~100K שורות, אבל בעיקרון אפשרי — החלט והסבר בקומנט).
- הוסף עמודה `is_active_in_offroad` באמצעות `left_anti` או `left` join מול `off_road_vehicles`.

כתוב Parquet ל-`data/silver/<dataset_name>/`, partitioned by `shnat_yitzur` (לטבלאות שיש להן שנה).

> 🎯 **Deliverable:** Parquet נקי תחת `data/silver/`, רשומות בעייתיות תחת `_quarantine/`, פלט לוג שמראה ספירות לפני/אחרי.

---

### 🥇 Phase 4 — Gold Layer *(1.5 שעות)*

**מטרה:** טבלאות עסקיות עם `broadcast join`, אגרגציות ו-Window functions.

צור **חמש** טבלאות Gold (כל אחת ב-module נפרד תחת `src/gold/`):

#### 4.1 · `gold_fleet_by_manufacturer_year` — `fleet_by_manufacturer.py`

- **מקור:** `silver_active_vehicles_enriched`
- **broadcast join** עם `manufacturer_country.csv`
- **אגרגציה:** count לפי `(manufacturer_country, region, tozeret_nm, shnat_yitzur)`
- **שמירה:** partitioned by `region`

#### 4.2 · `gold_fuel_mix_yearly` — `fuel_mix_by_year.py`

- **מקור:** `silver_active_vehicles`
- **אגרגציה:** לכל `shnat_yitzur`, ספור כמה רכבים מכל סוג דלק
- **Window function:** הוסף עמודה `pct_of_year` (`sum/total per year * 100`)
- **מסנן:** רק שנות ייצור 2010+

#### 4.3 · `gold_vehicle_age_analysis` — `age_analysis.py`

- UDF שני: `age_tier(year: int) → str` שמחזיר:
  - `"NEW"` (0–3)
  - `"MID"` (4–10)
  - `"OLD"` (11–20)
  - `"VINTAGE"` (>20)
- **אגרגציה** לפי `(baalut, age_tier, fuel_type_normalized)` → count + percent

#### 4.4 · `gold_disabled_tags_summary` — `disabled_tags_summary.py`

- **מקור:** `silver_disabled_tags` + `silver_active_vehicles`
- **broadcast join** עם `color_groups.csv`
- ספור תגי נכה לפי שנת הנפקה, צבע, color_group
- **Window:** `rank()` של color_groups בכל שנה

#### 4.5 · `gold_monthly_fuel_cost_estimate` — `monthly_fuel_cost.py`

- **מקור:** `silver_active_vehicles_enriched` + `fuel_prices_monthly.csv` (broadcast)
- **הנחה:** רכב ממוצע צורך 8 ליטר/100 ק"מ ונוסע 1,250 ק"מ/חודש (=100 ליטר). חשב עלות דלק חודשית משוערת לכל סוג דלק ב-12 החודשים האחרונים.
- **אגרגציה:** `(year_month, sug_delek_nm, region)` → total estimated NIS

> 💡 **טיפ:** לפני כתיבת כל טבלת Gold השתמש ב-`coalesce(1)` או `coalesce(4)` (לפי גודל) כדי להימנע מהרבה קבצים קטנים.
>
> 🎯 **Deliverable:** 5 תיקיות Parquet תחת `data/gold/`.

---

### ⚡ Phase 5 — אופטימיזציה ולוגינג *(45 דק')*

1. הוסף `cache()` ל-DataFrame של `silver_active_vehicles` (ב-`enrich_vehicles.py`) — הוא נטען פעמיים בשלב Gold.
2. ב-`pipeline.py` הוסף **מדידת זמן ריצה** לכל שלב (`time.perf_counter()`) ולוג בפורמט:
   ```
   [INFO] bronze.ingest_active completed in 12.34s, rows=4,138,808
   ```
3. הרץ עם `explain()` על אחד ה-Joins ב-Gold ובדוק שאכן נבחר `BroadcastHashJoin`. שמור פלט תחת `logs/explain_gold_fleet.txt`.
4. הגדר ב-`SparkSession`:
   - `spark.sql.shuffle.partitions=8` (לסביבת לימוד מקומית)
   - `spark.sql.adaptive.enabled=true`
   - `spark.serializer=org.apache.spark.serializer.KryoSerializer`

> 🎯 **Deliverable:** `logs/pipeline_run.log` + `logs/explain_gold_fleet.txt`.

---

### 🎁 Phase 6 — Bonus *(אופציונלי, 30 דק')*

בחר אחד או יותר:

- ✨ כתוב 2 unit tests תחת `tests/` עבור ה-UDFs (pytest + `chispa` או `pyspark.testing`).
- ✨ הוסף **Data Quality checks** (great-expectations / קוד פנימי): לוודא ש-`shnat_yitzur >= 1950`, ש-`mispar_rechev` לא ריק.
- ✨ צור Gold נוסף: **התפלגות יצרני רכב לפי יבשת (region)** עם `pivot`.

---

## ▶️ איך להריץ

```bash
# pipeline מלא
python -m src.pipeline --layer all

# שכבה ספציפית
python -m src.pipeline --layer bronze
python -m src.pipeline --layer silver
python -m src.pipeline --layer gold

# טבלת gold ספציפית
python -m src.pipeline --layer gold --table fleet_by_manufacturer
```

---

## 🎓 קריטריוני הערכה

| תחום | משקל |
|:---|:---:|
| Medallion architecture (Bronze→Silver→Gold ברורים) | **20%** |
| איכות קוד (מודולריות, type hints, naming) | **15%** |
| `join` נכון (כולל broadcast במקומות הנכונים) | **15%** |
| UDFs ו-Window functions שעובדים נכון | **15%** |
| Data quality (quarantine, dedup, NULL handling) | **15%** |
| אופטימיזציה (`cache`, `coalesce`, `partitionBy`) | **10%** |
| לוגינג ודוקומנטציה | **10%** |

---

## 💡 טיפים

> **⚠️ אל תטען inferSchema** על קובץ של 872 MB – זה יסרוק את כל הקובץ פעמיים.

> **📝 שים לב לקידוד:** שני קבצים הם `ISO-8859`/`Windows-1255` ושניים UTF-8. השתמש ב-`option("encoding", "...")`.

> **🔤 בעברית** הצליל `'` (גרש) חוזר בצבעים – שמור אותם as-is, אל תנקה אגרסיבית.

> **📢 `broadcast`** הוא רמז (`F.broadcast(df)`); ודא עם `explain()` שזה נבחר.

> **💾 אם Spark "מתעצבן" על זיכרון:** הקטן את `active_vehicles` ע"י `sample(0.1, seed=42)` בזמן פיתוח, ובסוף הסר את ה-sampling.

---

<div style="text-align:center; font-size: 18pt; margin-top: 30pt;">

**בהצלחה! 🚗💨**

</div>
