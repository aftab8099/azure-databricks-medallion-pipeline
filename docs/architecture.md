# Architecture — Azure Databricks Medallion Pipeline

## Diagram

```mermaid
flowchart LR
    subgraph Source
        CSV[E-commerce CSV files<br/>orders / customers / products / returns]
    end
    subgraph ADLS["ADLS Gen2"]
        LAND[landing]
    end
    subgraph DBX["Azure Databricks (Unity Catalog)"]
        BRONZE[bronze_* Delta tables<br/>Auto Loader, raw]
        SILVER[silver_orders<br/>clean, MERGE upsert]
        QUAR[quarantine_orders<br/>bad rows + reason]
        DIM[dim_customer<br/>SCD Type 2]
        GOLD[gold_* aggregates<br/>daily / category / RFM / returns]
    end
    PBI[Power BI / SQL analytics]
    CSV --> LAND -->|01_bronze_ingest<br/>cloudFiles + checkpoint| BRONZE
    BRONZE -->|02_silver_transform<br/>dedup + DQ + MERGE| SILVER
    BRONZE --> QUAR
    BRONZE -->|customer updates| DIM
    SILVER -->|03_gold_aggregates| GOLD
    GOLD --> PBI
    SILVER --> PBI
```

## Local ↔ Databricks mapping

| Azure / Databricks | Local stand-in in this repo |
|---|---|
| ADLS Gen2 landing container | `data/landing/` |
| Auto Loader (cloudFiles) + checkpoint | `src/generate_data.py` + bronze folder copy |
| Bronze/silver/gold Delta tables | `data/bronze`, `data/silver`, `data/gold` CSVs |
| PySpark window dedup + DQ flags | `src/transform.py: validate_orders` |
| Delta MERGE upsert + SCD2 merge | `src/transform.py: build_scd2` (same rules) |
| Spark SQL gold aggregates | `src/transform.py: gold_*` functions |
| Databricks Jobs workflow | `python -m src.run_pipeline` |

PySpark/Delta are not installed on the build machine, so the local run uses
the Python standard library implementing identical logic. The notebooks in
`notebooks/` contain the real PySpark + Delta code for Databricks.

## Interview explanation guide (simple English)

Samjho, ratta mat maro — interviewer ko flow samajh aana chahiye.

**One-line summary:**
> "I built a medallion-architecture pipeline on Azure Databricks. Auto Loader
> ingests e-commerce files from ADLS into bronze Delta tables, PySpark cleans
> and deduplicates them into silver with a quarantine table for bad rows and
> an SCD Type 2 customer dimension, and gold Delta tables serve daily sales,
> category and RFM aggregates to BI."

**Layer by layer:**

1. **Bronze** — "Raw data, bilkul untouched, sirf ingestion time aur source
   file add kiya. Logic galat nikle to yahin se reprocess kar sakte hain."
2. **Auto Loader** — "cloudFiles nayi files ko incrementally uthata hai.
   Checkpoint yaad rakhta hai kaunsi file ho gayi, schema location schema
   evolution handle karta hai. availableNow trigger matlab batch jaisa
   behaviour, 24x7 stream ka kharcha nahi."
3. **Silver** — "Window function se duplicate order hataye, DQ checks lagaye.
   Bad rows delete nahi — quarantine table me reason ke saath. Clean data
   Delta MERGE se upsert hota hai, isliye pipeline dobara chalane se
   duplicate nahi banta — idempotent hai."
4. **SCD Type 2** — "Customer city change kare to purani row overwrite nahi
   karte. Use expire karke nayi version row daalte hain, taaki 'us time par
   customer kahan tha' wala sawal jawab de sake."
5. **Gold** — "Business-ready aggregates — daily sales, category performance,
   customer RFM. BI ko raw orders scan nahi karne padte."
6. **Unity Catalog** — "Catalog.schema.table namespace, governance aur access
   control ek jagah. ADLS access managed identity se, keys kahin store nahi."

**Follow-up Q&A:**

- *Delta Lake kyun, plain Parquet kyun nahi?* → Delta Parquet ke upar
  transaction log deta hai: ACID transactions, MERGE/upsert, time travel,
  schema enforcement/evolution. Plain Parquet me update/delete aur
  concurrent-write safety nahi hoti.
- *ACID matlab?* → Atomicity (pura write ya kuch nahi), Consistency,
  Isolation (parallel writers ek dusre ka data kharab nahi karte),
  Durability. Delta log har commit ko version banata hai.
- *Time travel ka use?* → Galat load ho jaye to `VERSION AS OF` se purana
  version padh sakte hain ya restore kar sakte hain; audit ke liye bhi.
- *Schema evolution?* → Naya column aaye to mergeSchema / Auto Loader schema
  location use absorb kar leta hai; breaking change par pipeline fail hona
  chahiye, chup-chaap galat data nahi jana chahiye.
- *Small files problem?* → Bahut saari chhoti files query slow karti hain.
  OPTIMIZE compaction karta hai; liquid clustering data ko filter columns ke
  hisaab se organise rakhta hai.
- *Partitioning vs liquid clustering?* → Partitioning me column pehle se
  fix karna padta hai aur galat choice = tiny partitions. Liquid clustering
  (DBR 15.2+, Unity Catalog) incremental hai aur baad me badal sakte hain.
  Is project ka data chhota hai, isliye date partition nahi kiya.
- *Auto Loader vs batch read?* → Batch har run me saari files padhta hai;
  Auto Loader sirf nayi files, checkpoint ke saath. Files badhne par yahi
  farak cost aur time bachata hai.
- *VACUUM kab?* → Purani unreferenced files delete karne ke liye, lekin
  retention 7 din se kam kabhi nahi, warna time travel toot jayega.
- *Honest limit?* → "Data synthetic hai, pipeline locally fully tested hai
  (14 tests), notebooks aur Bicep ready hain; live Databricks deployment
  mera next step hai." Ye honesty plus point hai.
