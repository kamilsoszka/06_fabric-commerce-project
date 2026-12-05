# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import requests
repo = "kamilsoszka/06_fabric-commerce-project"
branch = requests.get(f"https://api.github.com/repos/{repo}").json().get("default_branch", "main")
tree = requests.get(f"https://api.github.com/repos/{repo}/git/trees/{branch}?recursive=1").json()
print("BRANCH:", branch)
for item in tree.get("tree", []):
    if item["type"] == "blob":
        print(item["path"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.request
import urllib.error

repo = "kamilsoszka/06_fabric-commerce-project"
branch = "main"

files = [
    "LoadAdventureWorks.CopyJob/copyjob-content.json",
    "TransformAdventureWorks.Notebook/notebook-content.py",
    "CommerceSemanticModel.SemanticModel/definition/database.tmdl",
    "CommerceSemanticModel.SemanticModel/definition/model.tmdl",
    "CommerceSemanticModel.SemanticModel/definition/expressions.tmdl",
    "CommerceSemanticModel.SemanticModel/definition/tables/dax.tmdl",
]

for path in files:
    url = f"https://raw.githubusercontent.com/{repo}/{branch}/{path}"
    print(f"\n{'=' * 80}\nFILE: {path}\n{'=' * 80}")
    try:
        with urllib.request.urlopen(url) as resp:
            print(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        print(f"BŁĄD HTTP {e.code}: {e.reason} -> {url}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.request

base = "https://raw.githubusercontent.com/kamilsoszka/06_fabric-commerce-project/main"

tmdl_files = [
    "CommerceSemanticModel.SemanticModel/definition/database.tmdl",
    "CommerceSemanticModel.SemanticModel/definition/model.tmdl",
    "CommerceSemanticModel.SemanticModel/definition/expressions.tmdl",
    "CommerceSemanticModel.SemanticModel/definition/tables/dax.tmdl",
]

for path in tmdl_files:
    print(f"\n{'=' * 60}\nFILE: {path}\n{'=' * 60}")
    with urllib.request.urlopen(f"{base}/{path}") as r:
        print(r.read().decode("utf-8"))

nb_path = "TransformAdventureWorks.Notebook/notebook-content.py"
with urllib.request.urlopen(f"{base}/{nb_path}") as r:
    lines = r.read().decode("utf-8").splitlines()

print(f"\n{'=' * 60}\n{nb_path} (łącznie linii: {len(lines)}, pokazuję 375..650)\n{'=' * 60}")
print("\n".join(f"{i+1}: {line}" for i, line in enumerate(lines[375:650], start=375)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.request

url = "https://raw.githubusercontent.com/kamilsoszka/06_fabric-commerce-project/main/TransformAdventureWorks.Notebook/notebook-content.py"
with urllib.request.urlopen(url) as r:
    lines = r.read().decode("utf-8").splitlines()

print("\n".join(f"{i+1}: {line}" for i, line in enumerate(lines[650:1000], start=650)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.request

base = "https://raw.githubusercontent.com/kamilsoszka/06_fabric-commerce-project/main"

with urllib.request.urlopen(f"{base}/TransformAdventureWorks.Notebook/notebook-content.py") as r:
    lines = r.read().decode("utf-8").splitlines()

print("\n".join(f"{i+1}: {line}" for i, line in enumerate(lines[1000:], start=1000)))

print(f"\n{'=' * 60}\nFILE: relationships.tmdl\n{'=' * 60}")
with urllib.request.urlopen(f"{base}/CommerceSemanticModel.SemanticModel/definition/relationships.tmdl") as r:
    print(r.read().decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.request

base = "https://raw.githubusercontent.com/kamilsoszka/06_fabric-commerce-project/main/CommerceSemanticModel.SemanticModel/definition/tables"
tables = ["dim_customer.tmdl", "dim_date.tmdl", "dim_product.tmdl", "fact_sales.tmdl"]

for t in tables:
    print(f"\n{'=' * 60}\nFILE: {t}\n{'=' * 60}")
    with urllib.request.urlopen(f"{base}/{t}") as r:
        print(r.read().decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.request

url = "https://raw.githubusercontent.com/kamilsoszka/06_fabric-commerce-project/main/README.md"
with urllib.request.urlopen(url) as r:
    text = r.read().decode("utf-8")

print(f"README.md (znaków: {len(text)}, linii: {len(text.splitlines())})\n{'=' * 60}")
print(text)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

for schema in ["bronze", "silver", "gold"]:
    print(f"\n=== SCHEMA: {schema} ===")
    try:
        rows = spark.sql(f"SHOW TABLES IN {schema}").collect()
    except Exception as e:
        print(f"Brak schematu {schema}: {e}")
        continue
    for r in rows:
        full_name = f"{schema}.{r['tableName']}"
        df = spark.table(full_name)
        cnt = df.count()
        cols = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
        info = ""
        for c in ["ModifiedDate", "OrderDate"]:
            if c in df.columns:
                mm = df.agg(F.min(c), F.max(c)).first()
                info += f" | {c}: {mm[0]}..{mm[1]}"
        print(f"- {full_name} (rows={cnt}{info})")
        print(f"  cols: {cols}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

base = "abfss://8f884394-33ba-4d62-bed2-a3f3e69c2dc0@onelake.dfs.fabric.microsoft.com/d99dfe8a-81cb-4e39-9c51-28f1a1120ecf/Tables"

for schema_dir in notebookutils.fs.ls(base):
    if not schema_dir.isDir:
        continue
    schema = schema_dir.name.rstrip("/")
    print(f"\n=== SCHEMA: {schema} ===")
    for tbl_dir in notebookutils.fs.ls(schema_dir.path):
        if not tbl_dir.isDir:
            continue
        tbl = tbl_dir.name.rstrip("/")
        try:
            df = spark.read.format("delta").load(tbl_dir.path)
            cnt = df.count()
            cols = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
            info = ""
            for c in ["ModifiedDate", "OrderDate"]:
                if c in df.columns:
                    mm = df.agg(F.min(c), F.max(c)).first()
                    info += f" | {c}: {mm[0]}..{mm[1]}"
            print(f"- {schema}.{tbl} (rows={cnt}{info})")
            print(f"  cols: {cols}")
        except Exception as e:
            print(f"- {schema}.{tbl} (pominięto: {e})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}"}

r = requests.get(f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items", headers=headers)
r.raise_for_status()

for item in sorted(r.json().get("value", []), key=lambda x: (x["type"], x["displayName"])):
    print(f"{item['type']:22} | {item['displayName']:32} | {item['id']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
copy_job_id = "06d97273-bce7-434d-8467-6ffdf2a58a27"
headers = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}"}

r = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/copyJobs/{copy_job_id}/getDefinition",
    headers=headers,
)
if r.status_code == 202:
    op_url = r.headers["Location"]
    while True:
        time.sleep(int(r.headers.get("Retry-After", 2)))
        poll = requests.get(op_url, headers=headers).json()
        if poll.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if poll["status"] != "Succeeded":
                raise RuntimeError(poll)
            r = requests.get(f"{op_url}/result", headers=headers)
            break

r.raise_for_status()
for part in r.json()["definition"]["parts"]:
    print(f"=== {part['path']} ===")
    print(base64.b64decode(part["payload"]).decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, copy, json, time, requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
copy_job_id = "06d97273-bce7-434d-8467-6ffdf2a58a27"
headers = {
    "Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}",
    "Content-Type": "application/json",
}

r = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/copyJobs/{copy_job_id}/getDefinition",
    headers=headers,
)
r.raise_for_status()
parts = {p["path"]: p["payload"] for p in r.json()["definition"]["parts"]}
orig = json.loads(base64.b64decode(parts["copyjob-content.json"]).decode("utf-8"))

def try_update(label, content_obj):
    payload = {
        "definition": {
            "parts": [
                {
                    "path": "copyjob-content.json",
                    "payload": base64.b64encode(json.dumps(content_obj, indent=2).encode("utf-8")).decode("utf-8"),
                    "payloadType": "InlineBase64",
                },
                {"path": ".platform", "payload": parts[".platform"], "payloadType": "InlineBase64"},
            ]
        }
    }
    resp = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/copyJobs/{copy_job_id}/updateDefinition",
        headers=headers,
        json=payload,
    )
    print(f"{label}: HTTP {resp.status_code} | {resp.text[:300]}")
    return resp.ok

# Test 1: ModifiedDate + Merge (bez upsertSettings)
c1 = copy.deepcopy(orig)
for act in c1["activities"]:
    act["properties"]["source"]["changeDataSettings"]["columns"] = [
        {"name": "ModifiedDate", "type": "DateTime", "physicalType": "datetime"}
    ]
    act["properties"]["destination"]["writeBehavior"] = "Merge"

if not try_update("Test1 (ModifiedDate + Merge)", c1):
    # Test 2: samo ModifiedDate + Append
    c2 = copy.deepcopy(orig)
    for act in c2["activities"]:
        act["properties"]["source"]["changeDataSettings"]["columns"] = [
            {"name": "ModifiedDate", "type": "DateTime", "physicalType": "datetime"}
        ]
    try_update("Test2 (ModifiedDate + Append)", c2)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time, requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
copy_job_id = "06d97273-bce7-434d-8467-6ffdf2a58a27"
lh_id = "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
headers = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}"}

run = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items/{copy_job_id}/jobs/instances?jobType=Execute",
    headers=headers,
)
run.raise_for_status()
job_url = run.headers["Location"]

while True:
    time.sleep(5)
    st = requests.get(job_url, headers=headers).json()
    print("Job status:", st.get("status"))
    if st.get("status") in ("Completed", "Failed", "Cancelled", "Deduped"):
        if st["status"] != "Completed":
            raise RuntimeError(f"CopyJob failed: {st}")
        break

base_abfss = f"abfss://{ws_id}@onelake.dfs.fabric.microsoft.com/{lh_id}/Tables/bronze"
checks = {
    "customer": "CustomerID",
    "product": "ProductID",
    "product_category": "ProductCategoryID",
    "sales_order_detail": "SalesOrderDetailID",
    "sales_order_header": "SalesOrderID",
}
for tbl, pk in checks.items():
    df = spark.read.format("delta").load(f"{base_abfss}/{tbl}")
    print(f"bronze.{tbl:20} | rows={df.count()} | distinct({pk})={df.select(pk).distinct().count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, requests
from pyspark.sql import functions as F

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
lh_id = "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
nb_id = "32c794a2-da0b-489c-b972-55383831f0c8"
base_abfss = f"abfss://{ws_id}@onelake.dfs.fabric.microsoft.com/{lh_id}/Tables/bronze"

for tbl, cols in [
    ("customer", ["CustomerID", "FirstName", "LastName", "CompanyName", "ModifiedDate"]),
    ("product", ["ProductID", "Name", "ProductNumber", "Color", "ProductCategoryID", "ListPrice", "StandardCost", "ModifiedDate"]),
]:
    df = spark.read.format("delta").load(f"{base_abfss}/{tbl}")
    nulls = df.agg(*[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]).first().asDict()
    print(f"bronze.{tbl} (rows={df.count()}) NULLs:", nulls)

headers = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}"}
r = requests.post(f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/notebooks/{nb_id}/getDefinition", headers=headers)
if r.status_code == 202:
    op = r.headers["Location"]
    while True:
        time.sleep(2)
        p = requests.get(op, headers=headers).json()
        if p.get("status") in ("Succeeded", "Failed", "Cancelled"):
            r = requests.get(f"{op}/result", headers=headers)
            break
r.raise_for_status()
for part in r.json()["definition"]["parts"]:
    print(f"PART: {part['path']} (len={len(part['payload'])})")
    if part["path"] == ".platform":
        print(base64.b64decode(part["payload"]).decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, time, requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
nb_id = "32c794a2-da0b-489c-b972-55383831f0c8"
headers = {
    "Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}",
    "Content-Type": "application/json",
}

def wait_lro(resp):
    if resp.status_code != 202:
        resp.raise_for_status()
        return resp
    op_url = resp.headers["Location"]
    while True:
        time.sleep(int(resp.headers.get("Retry-After", 2)))
        poll = requests.get(op_url, headers=headers).json()
        if poll.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if poll["status"] != "Succeeded":
                raise RuntimeError(f"LRO failed: {poll}")
            return requests.get(f"{op_url}/result", headers=headers)

# Pobierz .platform z aktualnej definicji
r = wait_lro(requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/notebooks/{nb_id}/getDefinition",
    headers=headers,
))
parts = {p["path"]: p["payload"] for p in r.json()["definition"]["parts"]}

nb_source = '''# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf",
# META       "default_lakehouse_name": "CommerceLakehouse",
# META       "default_lakehouse_workspace_id": "8f884394-33ba-4d62-bed2-a3f3e69c2dc0",
# META       "known_lakehouses": [
# META         {
# META           "id": "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

run_mode = "incremental"
execution_id = ""
max_quarantine_pct = 5.0
vacuum_retention_hours = 168
drop_legacy_dax = False

# CELL ********************

import json
import uuid
from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Enable V-Order and optimized Delta writes for Direct Lake performance
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")

run_id = execution_id.strip() if isinstance(execution_id, str) and execution_id.strip() else str(uuid.uuid4())
run_mode_norm = str(run_mode).strip().lower()
if run_mode_norm not in ("incremental", "full"):
    raise ValueError(f"Invalid run_mode='{run_mode}'. Expected 'incremental' or 'full'.")

max_quarantine_pct_val = float(max_quarantine_pct)
vacuum_hours_val = int(vacuum_retention_hours)
drop_dax_flag = str(drop_legacy_dax).strip().lower() == "true"

for schema_name in ("meta", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

dq_buffer = []

def log_dq(layer, table_name, rule_name, severity, total_rows, failed_rows, status, details=""):
    dq_buffer.append((
        run_id,
        datetime.now(timezone.utc),
        str(layer),
        str(table_name),
        str(rule_name),
        str(severity),
        int(total_rows),
        int(failed_rows),
        str(status),
        str(details),
    ))

def flush_dq_results():
    if not dq_buffer:
        return
    schema_ddl = (
        "run_id STRING, executed_at TIMESTAMP, layer STRING, table_name STRING, "
        "rule_name STRING, severity STRING, total_rows BIGINT, failed_rows BIGINT, "
        "status STRING, details STRING"
    )
    dq_df = spark.createDataFrame(dq_buffer, schema=schema_ddl)
    dq_df.write.format("delta").mode("append").saveAsTable("meta.dq_results")
    dq_buffer.clear()

def table_exists(full_name):
    return spark.catalog.tableExists(full_name)

def get_watermark(source_table):
    if run_mode_norm == "full" or not table_exists("meta.watermarks"):
        return None
    row = (
        spark.table("meta.watermarks")
        .filter(F.col("source_table") == source_table)
        .select("watermark_ts")
        .first()
    )
    return row["watermark_ts"] if row else None

def upsert_watermarks(wm_rows):
    if not wm_rows:
        return
    schema_ddl = "source_table STRING, watermark_ts TIMESTAMP, updated_at TIMESTAMP, run_id STRING"
    now_ts = datetime.now(timezone.utc)
    rows = [(tbl, wm, now_ts, run_id) for tbl, wm in wm_rows if wm is not None]
    if not rows:
        return
    src_df = spark.createDataFrame(rows, schema=schema_ddl)
    if not table_exists("meta.watermarks"):
        src_df.write.format("delta").mode("overwrite").saveAsTable("meta.watermarks")
    else:
        (
            DeltaTable.forName(spark, "meta.watermarks").alias("t")
            .merge(src_df.alias("s"), "t.source_table = s.source_table")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

def read_deduplicated_bronze(table_name, pk_col):
    df = spark.table(table_name)
    w = Window.partitionBy(pk_col).orderBy(F.col("ModifiedDate").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

def fail_critical(layer, table_name, rule_name, total_rows, failed_rows, message):
    log_dq(layer, table_name, rule_name, "CRITICAL", total_rows, failed_rows, "FAILED", message)
    raise ValueError(f"[{layer}.{table_name}] {rule_name}: {message}")

try:
    # ------------------------------------------------------------
    # 1. Read & validate Bronze sources
    # ------------------------------------------------------------
    required_bronze_cols = {
        "bronze.customer": ["CustomerID", "FirstName", "LastName", "CompanyName", "ModifiedDate"],
        "bronze.product": ["ProductID", "Name", "ProductNumber", "Color", "ProductCategoryID", "StandardCost", "ListPrice", "ModifiedDate"],
        "bronze.product_category": ["ProductCategoryID", "Name", "ModifiedDate"],
        "bronze.sales_order_header": ["SalesOrderID", "OrderDate", "DueDate", "ShipDate", "Status", "CustomerID", "ModifiedDate"],
        "bronze.sales_order_detail": ["SalesOrderID", "SalesOrderDetailID", "OrderQty", "ProductID", "UnitPrice", "UnitPriceDiscount", "ModifiedDate"],
    }
    pk_map = {
        "bronze.customer": "CustomerID",
        "bronze.product": "ProductID",
        "bronze.product_category": "ProductCategoryID",
        "bronze.sales_order_header": "SalesOrderID",
        "bronze.sales_order_detail": "SalesOrderDetailID",
    }

    bronze_dfs = {}
    bronze_max_wm = {}

    for tbl, req_cols in required_bronze_cols.items():
        raw_df = spark.table(tbl)
        missing = [c for c in req_cols if c not in raw_df.columns]
        if missing:
            fail_critical("bronze", tbl.split(".")[1], "required_columns", 0, len(missing), f"Missing columns: {missing}")

        dedup_df = read_deduplicated_bronze(tbl, pk_map[tbl]).cache()
        cnt = dedup_df.count()
        if cnt == 0:
            fail_critical("bronze", tbl.split(".")[1], "non_empty_source", 0, 1, "Table is empty.")

        null_pk = dedup_df.filter(F.col(pk_map[tbl]).isNull()).count()
        if null_pk > 0:
            fail_critical("bronze", tbl.split(".")[1], "non_null_pk", cnt, null_pk, f"Null PKs found: {null_pk}")

        log_dq("bronze", tbl.split(".")[1], "schema_and_pk_check", "CRITICAL", cnt, 0, "PASSED")
        bronze_dfs[tbl] = dedup_df
        bronze_max_wm[tbl] = dedup_df.agg(F.max("ModifiedDate")).first()[0]

    customers = bronze_dfs["bronze.customer"]
    products = bronze_dfs["bronze.product"]
    categories = bronze_dfs["bronze.product_category"]
    orders = bronze_dfs["bronze.sales_order_header"]
    order_details = bronze_dfs["bronze.sales_order_detail"]

    # ------------------------------------------------------------
    # 2. Gold Dimensions: dim_customer (MERGE) & dim_product (SCD2)
    # ------------------------------------------------------------
    dim_customer_src = (
        customers
        .select(
            F.col("CustomerID").cast("bigint").alias("customer_id"),
            F.trim(F.concat_ws(" ", F.col("FirstName"), F.col("LastName"))).cast("string").alias("customer_name"),
            F.col("CompanyName").cast("string").alias("company_name"),
        )
    )
    if not table_exists("gold.dim_customer"):
        dim_customer_src.write.format("delta").mode("overwrite").saveAsTable("gold.dim_customer")
    else:
        (
            DeltaTable.forName(spark, "gold.dim_customer").alias("t")
            .merge(dim_customer_src.alias("s"), "t.customer_id = s.customer_id")
            .whenMatchedUpdate(
                condition="coalesce(t.customer_name, '') != coalesce(s.customer_name, '') OR coalesce(t.company_name, '') != coalesce(s.company_name, '')",
                set={"customer_name": "s.customer_name", "company_name": "s.company_name"},
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    log_dq("gold", "dim_customer", "dimension_merge", "CRITICAL", dim_customer_src.count(), 0, "PASSED")

    # SCD Type 2 for gold.dim_product
    dim_product_incoming = (
        products.alias("p")
        .join(categories.alias("pc"), F.col("p.ProductCategoryID") == F.col("pc.ProductCategoryID"), "left")
        .select(
            F.col("p.ProductID").cast("bigint").alias("product_id"),
            F.col("p.Name").cast("string").alias("product_name"),
            F.col("p.ProductNumber").cast("string").alias("product_number"),
            F.col("p.Color").cast("string").alias("product_color"),
            F.col("p.ProductCategoryID").cast("bigint").alias("product_category_id"),
            F.col("pc.Name").cast("string").alias("product_category_name"),
            F.col("p.StandardCost").cast("decimal(18,4)").alias("standard_cost"),
            F.col("p.ListPrice").cast("decimal(18,4)").alias("list_price"),
            F.greatest(F.col("p.ModifiedDate"), F.coalesce(F.col("pc.ModifiedDate"), F.col("p.ModifiedDate"))).alias("source_modified_at"),
        )
        .withColumn(
            "attribute_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("product_name"), F.lit("")),
                    F.coalesce(F.col("product_number"), F.lit("")),
                    F.coalesce(F.col("product_color"), F.lit("")),
                    F.coalesce(F.col("product_category_id").cast("string"), F.lit("")),
                    F.coalesce(F.col("product_category_name"), F.lit("")),
                    F.coalesce(F.col("standard_cost").cast("string"), F.lit("")),
                    F.coalesce(F.col("list_price").cast("string"), F.lit("")),
                ),
                256,
            ),
        )
    )

    scd2_init_needed = (
        not table_exists("gold.dim_product")
        or "product_sk" not in spark.table("gold.dim_product").columns
        or run_mode_norm == "full"
    )

    if scd2_init_needed:
        w_sk = Window.orderBy("product_id")
        dim_product_init = (
            dim_product_incoming
            .withColumn("product_sk", F.row_number().over(w_sk).cast("bigint"))
            .withColumn("effective_from", F.to_timestamp(F.lit("1900-01-01 00:00:00")))
            .withColumn("effective_to", F.to_timestamp(F.lit("9999-12-31 23:59:59")))
            .withColumn("is_current", F.lit(True))
            .select(
                "product_sk", "product_id", "product_name", "product_number", "product_color",
                "product_category_id", "product_category_name", "standard_cost", "list_price",
                "attribute_hash", "effective_from", "effective_to", "is_current",
            )
        )
        dim_product_init.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_product")
        scd2_changes = dim_product_init.count()
    else:
        existing_dim = spark.table("gold.dim_product")
        max_sk = existing_dim.agg(F.coalesce(F.max("product_sk"), F.lit(0))).first()[0]
        current_dim = existing_dim.filter(F.col("is_current") == True).select("product_id", "attribute_hash", "effective_from")

        changes_df = (
            dim_product_incoming.alias("s")
            .join(current_dim.alias("t"), F.col("s.product_id") == F.col("t.product_id"), "left")
            .filter(F.col("t.product_id").isNull() | (F.col("s.attribute_hash") != F.col("t.attribute_hash")))
            .select(
                "s.*",
                F.when(
                    F.col("t.product_id").isNull(),
                    F.to_timestamp(F.lit("1900-01-01 00:00:00")),
                ).otherwise(
                    F.greatest(F.col("s.source_modified_at"), F.expr("t.effective_from + INTERVAL 1 SECOND"))
                ).alias("new_effective_from"),
            )
            .cache()
        )
        scd2_changes = changes_df.count()
        if scd2_changes > 0:
            # Close existing active versions for changed product_ids
            (
                DeltaTable.forName(spark, "gold.dim_product").alias("t")
                .merge(changes_df.alias("s"), "t.product_id = s.product_id AND t.is_current = true")
                .whenMatchedUpdate(
                    condition="t.attribute_hash != s.attribute_hash",
                    set={"effective_to": "s.new_effective_from", "is_current": "false"},
                )
                .execute()
            )
            w_new = Window.orderBy("product_id")
            new_versions = (
                changes_df
                .withColumn("product_sk", (F.lit(max_sk) + F.row_number().over(w_new)).cast("bigint"))
                .withColumn("effective_from", F.col("new_effective_from"))
                .withColumn("effective_to", F.to_timestamp(F.lit("9999-12-31 23:59:59")))
                .withColumn("is_current", F.lit(True))
                .select(
                    "product_sk", "product_id", "product_name", "product_number", "product_color",
                    "product_category_id", "product_category_name", "standard_cost", "list_price",
                    "attribute_hash", "effective_from", "effective_to", "is_current",
                )
            )
            new_versions.write.format("delta").mode("append").saveAsTable("gold.dim_product")

    # Validate SCD2 invariants
    persisted_dim_product = spark.table("gold.dim_product")
    active_dups = persisted_dim_product.filter(F.col("is_current") == True).groupBy("product_id").count().filter(F.col("count") > 1).count()
    if active_dups > 0:
        fail_critical("gold", "dim_product", "scd2_single_active_row", persisted_dim_product.count(), active_dups, "Multiple active rows per product_id.")
    sk_dups = persisted_dim_product.groupBy("product_sk").count().filter(F.col("count") > 1).count()
    if sk_dups > 0:
        fail_critical("gold", "dim_product", "unique_surrogate_key", persisted_dim_product.count(), sk_dups, "Duplicate product_sk found.")
    log_dq("gold", "dim_product", "scd2_integrity", "CRITICAL", persisted_dim_product.count(), 0, "PASSED", f"changes={scd2_changes}")

    # ------------------------------------------------------------
    # 3. Incremental selection for Silver & Fact Sales
    # ------------------------------------------------------------
    silver_schema_upgrade = (
        not table_exists("silver.sales")
        or "row_hash" not in spark.table("silver.sales").columns
    )
    fact_schema_upgrade = (
        not table_exists("gold.fact_sales")
        or "product_sk" not in spark.table("gold.fact_sales").columns
    )

    wm_detail = get_watermark("bronze.sales_order_detail")
    wm_header = get_watermark("bronze.sales_order_header")
    wm_cust = get_watermark("bronze.customer")
    wm_prod = get_watermark("bronze.product")
    wm_cat = get_watermark("bronze.product_category")

    full_silver_rebuild = (
        run_mode_norm == "full"
        or silver_schema_upgrade
        or fact_schema_upgrade
        or wm_detail is None
        or wm_header is None
    )

    if full_silver_rebuild:
        target_details = order_details
    else:
        changed_order_ids_from_detail = order_details.filter(F.col("ModifiedDate") > F.lit(wm_detail)).select("SalesOrderID")
        changed_order_ids_from_header = orders.filter(F.col("ModifiedDate") > F.lit(wm_header)).select("SalesOrderID")
        changed_cust_ids = customers.filter(F.col("ModifiedDate") > F.lit(wm_cust)).select("CustomerID") if wm_cust else customers.limit(0).select("CustomerID")
        changed_prod_ids = products.filter(F.col("ModifiedDate") > F.lit(wm_prod)).select("ProductID") if wm_prod else products.limit(0).select("ProductID")
        changed_cat_ids = categories.filter(F.col("ModifiedDate") > F.lit(wm_cat)).select("ProductCategoryID") if wm_cat else categories.limit(0).select("ProductCategoryID")

        affected_orders = (
            changed_order_ids_from_detail
            .union(changed_order_ids_from_header)
            .union(orders.join(changed_cust_ids, "CustomerID", "inner").select("SalesOrderID"))
            .union(
                order_details
                .join(products.join(changed_cat_ids, "ProductCategoryID", "inner").select("ProductID").union(changed_prod_ids), "ProductID", "inner")
                .select("SalesOrderID")
            )
            .distinct()
        )
        target_details = order_details.join(affected_orders, "SalesOrderID", "inner")

    sales_candidate = (
        target_details.alias("d")
        .join(orders.alias("h"), F.col("d.SalesOrderID") == F.col("h.SalesOrderID"), "inner")
        .join(products.alias("p"), F.col("d.ProductID") == F.col("p.ProductID"), "left")
        .join(categories.alias("pc"), F.col("p.ProductCategoryID") == F.col("pc.ProductCategoryID"), "left")
        .join(customers.alias("c"), F.col("h.CustomerID") == F.col("c.CustomerID"), "left")
        .select(
            F.col("h.SalesOrderID").cast("bigint").alias("sales_order_id"),
            F.col("d.SalesOrderDetailID").cast("bigint").alias("sales_order_detail_id"),
            F.to_date(F.col("h.OrderDate")).alias("order_date"),
            F.to_date(F.col("h.DueDate")).alias("due_date"),
            F.to_date(F.col("h.ShipDate")).alias("ship_date"),
            F.col("h.Status").cast("integer").alias("order_status"),
            F.col("h.CustomerID").cast("bigint").alias("customer_id"),
            F.trim(F.concat_ws(" ", F.col("c.FirstName"), F.col("c.LastName"))).cast("string").alias("customer_name"),
            F.col("c.CompanyName").cast("string").alias("company_name"),
            F.col("d.ProductID").cast("bigint").alias("product_id"),
            F.col("p.Name").cast("string").alias("product_name"),
            F.col("p.ProductNumber").cast("string").alias("product_number"),
            F.col("p.Color").cast("string").alias("product_color"),
            F.col("p.ProductCategoryID").cast("bigint").alias("product_category_id"),
            F.col("pc.Name").cast("string").alias("product_category_name"),
            F.col("d.OrderQty").cast("integer").alias("order_quantity"),
            F.col("d.UnitPrice").cast("decimal(18,4)").alias("unit_price"),
            F.col("d.UnitPriceDiscount").cast("decimal(18,4)").alias("unit_price_discount"),
            (F.col("d.OrderQty") * F.col("d.UnitPrice") * (F.lit(1) - F.col("d.UnitPriceDiscount"))).cast("decimal(18,2)").alias("line_total"),
            F.greatest(
                F.col("d.ModifiedDate"),
                F.col("h.ModifiedDate"),
                F.coalesce(F.col("p.ModifiedDate"), F.col("d.ModifiedDate")),
                F.coalesce(F.col("c.ModifiedDate"), F.col("d.ModifiedDate")),
            ).alias("source_modified_at"),
        )
        .withColumn(
            "row_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("sales_order_id").cast("string"),
                    F.col("order_date").cast("string"),
                    F.coalesce(F.col("due_date").cast("string"), F.lit("")),
                    F.coalesce(F.col("ship_date").cast("string"), F.lit("")),
                    F.col("order_status").cast("string"),
                    F.col("customer_id").cast("string"),
                    F.coalesce(F.col("customer_name"), F.lit("")),
                    F.col("product_id").cast("string"),
                    F.coalesce(F.col("product_name"), F.lit("")),
                    F.col("order_quantity").cast("string"),
                    F.col("unit_price").cast("string"),
                    F.col("unit_price_discount").cast("string"),
                    F.col("line_total").cast("string"),
                ),
                256,
            ),
        )
        .cache()
    )

    candidate_count = sales_candidate.count()
    quarantined_count = 0
    merged_silver_count = 0

    if candidate_count > 0:
        # --------------------------------------------------------
        # 4. Row-level Data Quality & Quarantine
        # --------------------------------------------------------
        dup_w = Window.partitionBy("sales_order_detail_id")
        evaluated = (
            sales_candidate
            .withColumn("_pk_count", F.count("*").over(dup_w))
            .withColumn("_recalc_total", (F.col("order_quantity") * F.col("unit_price") * (F.lit(1) - F.col("unit_price_discount"))).cast("decimal(18,2)"))
            .withColumn(
                "dq_errors",
                F.array_compact(
                    F.array(
                        F.when(F.col("sales_order_detail_id").isNull() | F.col("sales_order_id").isNull(), F.lit("missing_order_keys")),
                        F.when(F.col("_pk_count") > 1, F.lit("duplicate_sales_order_detail_id")),
                        F.when(F.col("order_date").isNull(), F.lit("missing_order_date")),
                        F.when(F.col("customer_id").isNull() | F.col("customer_name").isNull() | (F.length(F.trim(F.col("customer_name"))) == 0), F.lit("missing_customer")),
                        F.when(F.col("product_id").isNull() | F.col("product_name").isNull() | F.col("product_number").isNull(), F.lit("missing_product")),
                        F.when(F.col("product_category_id").isNull() | F.col("product_category_name").isNull(), F.lit("missing_category")),
                        F.when(F.col("order_quantity").isNull() | (F.col("order_quantity") <= 0), F.lit("invalid_quantity")),
                        F.when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), F.lit("invalid_unit_price")),
                        F.when(F.col("unit_price_discount").isNull() | (F.col("unit_price_discount") < 0) | (F.col("unit_price_discount") > 1), F.lit("invalid_discount")),
                        F.when(F.col("line_total").isNull() | (F.col("line_total") < 0), F.lit("invalid_line_total")),
                        F.when(F.col("due_date") < F.col("order_date"), F.lit("due_date_before_order_date")),
                        F.when(F.col("ship_date") < F.col("order_date"), F.lit("ship_date_before_order_date")),
                        F.when(F.abs(F.col("line_total") - F.col("_recalc_total")) > F.lit(0.01), F.lit("line_total_mismatch")),
                    )
                ),
            )
            .cache()
        )

        quarantine_df = (
            evaluated
            .filter(F.size(F.col("dq_errors")) > 0)
            .drop("_pk_count", "_recalc_total")
            .withColumn("dq_error_reason", F.concat_ws("; ", F.col("dq_errors")))
            .withColumn("quarantined_at", F.current_timestamp())
            .withColumn("run_id", F.lit(run_id))
            .drop("dq_errors")
        )
        quarantined_count = quarantine_df.count()
        if quarantined_count > 0:
            quarantine_df.write.format("delta").mode("append").saveAsTable("silver.sales_quarantine")

        quarantine_pct = (quarantined_count / candidate_count) * 100.0
        log_dq(
            "silver",
            "sales",
            "row_level_business_rules",
            "QUARANTINE",
            candidate_count,
            quarantined_count,
            "QUARANTINED" if quarantined_count > 0 else "PASSED",
            f"quarantine_pct={quarantine_pct:.2f}%",
        )

        if quarantine_pct > max_quarantine_pct_val:
            fail_critical(
                "silver",
                "sales",
                "max_quarantine_threshold",
                candidate_count,
                quarantined_count,
                f"Quarantine rate {quarantine_pct:.2f}% exceeds threshold {max_quarantine_pct_val:.2f}%.",
            )

        valid_silver = (
            evaluated
            .filter(F.size(F.col("dq_errors")) == 0)
            .drop("_pk_count", "_recalc_total", "dq_errors")
            .cache()
        )
        merged_silver_count = valid_silver.count()

        if full_silver_rebuild:
            valid_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.sales")
        else:
            (
                DeltaTable.forName(spark, "silver.sales").alias("t")
                .merge(valid_silver.alias("s"), "t.sales_order_detail_id = s.sales_order_detail_id")
                .whenMatchedUpdate(condition="t.row_hash != s.row_hash", set={c: f"s.{c}" for c in valid_silver.columns})
                .whenNotMatchedInsertAll()
                .execute()
            )
    else:
        log_dq("silver", "sales", "incremental_batch", "QUARANTINE", 0, 0, "PASSED", "No new or modified rows since last watermark.")

    persisted_silver = spark.table("silver.sales")

    # ------------------------------------------------------------
    # 5. Gold Date Dimension & Fact Sales (MERGE)
    # ------------------------------------------------------------
    date_bounds = (
        persisted_silver
        .select(
            F.least(F.col("order_date"), F.col("due_date"), F.coalesce(F.col("ship_date"), F.col("due_date"))).alias("min_d"),
            F.greatest(F.col("order_date"), F.col("due_date"), F.coalesce(F.col("ship_date"), F.col("order_date"))).alias("max_d"),
        )
        .agg(F.min("min_d").alias("min_d"), F.max("max_d").alias("max_d"))
        .first()
    )
    if date_bounds["min_d"] is None or date_bounds["max_d"] is None:
        fail_critical("gold", "dim_date", "date_range_check", 0, 1, "Silver sales date range is empty.")

    dim_date_src = (
        spark.range(1)
        .select(F.explode(F.sequence(F.lit(date_bounds["min_d"]), F.lit(date_bounds["max_d"]), F.expr("INTERVAL 1 DAY"))).alias("full_date"))
        .select(
            F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.col("full_date"),
            F.year("full_date").alias("year"),
            F.quarter("full_date").alias("quarter_number"),
            F.concat(F.lit("Q"), F.quarter("full_date")).alias("quarter_name"),
            F.month("full_date").alias("month_number"),
            F.date_format("full_date", "MMMM").alias("month_name"),
            F.date_format("full_date", "yyyy-MM").alias("year_month"),
            F.weekofyear("full_date").alias("week_of_year"),
            F.dayofmonth("full_date").alias("day_of_month"),
            F.dayofweek("full_date").alias("day_of_week_number"),
            F.date_format("full_date", "EEEE").alias("day_of_week_name"),
            F.when(F.dayofweek("full_date").isin(1, 7), F.lit(True)).otherwise(F.lit(False)).alias("is_weekend"),
        )
    )
    dim_date_src.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_date")

    # Build Fact Sales using point-in-time SCD2 lookup to gold.dim_product
    silver_for_fact = persisted_silver if full_silver_rebuild else valid_silver
    if full_silver_rebuild or candidate_count > 0:
        dim_prod_scd2 = spark.table("gold.dim_product").select("product_sk", "product_id", "effective_from", "effective_to", "is_current")
        fact_src = (
            silver_for_fact.alias("s")
            .join(
                dim_prod_scd2.alias("dp"),
                (F.col("s.product_id") == F.col("dp.product_id"))
                & (F.col("s.order_date").cast("timestamp") >= F.col("dp.effective_from"))
                & (F.col("s.order_date").cast("timestamp") < F.col("dp.effective_to")),
                "left",
            )
            .select(
                F.col("s.sales_order_detail_id").cast("bigint").alias("sales_order_detail_id"),
                F.col("s.sales_order_id").cast("bigint").alias("sales_order_id"),
                F.date_format(F.col("s.order_date"), "yyyyMMdd").cast("int").alias("order_date_key"),
                F.when(F.col("s.due_date").isNotNull(), F.date_format(F.col("s.due_date"), "yyyyMMdd").cast("int")).alias("due_date_key"),
                F.when(F.col("s.ship_date").isNotNull(), F.date_format(F.col("s.ship_date"), "yyyyMMdd").cast("int")).alias("ship_date_key"),
                F.col("s.customer_id").cast("bigint").alias("customer_id"),
                F.col("s.product_id").cast("bigint").alias("product_id"),
                F.col("dp.product_sk").cast("bigint").alias("product_sk"),
                F.col("s.order_status").cast("int").alias("order_status"),
                F.col("s.order_quantity").cast("int").alias("order_quantity"),
                F.col("s.unit_price").cast("decimal(18,4)").alias("unit_price"),
                F.col("s.unit_price_discount").cast("decimal(18,4)").alias("unit_price_discount"),
                F.col("s.line_total").cast("decimal(18,2)").alias("line_total"),
            )
        )
        if full_silver_rebuild:
            fact_src.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.fact_sales")
        else:
            (
                DeltaTable.forName(spark, "gold.fact_sales").alias("t")
                .merge(fact_src.alias("s"), "t.sales_order_detail_id = s.sales_order_detail_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

    # ------------------------------------------------------------
    # 6. Referential Integrity & Silver-to-Gold Reconciliation
    # ------------------------------------------------------------
    persisted_fact = spark.table("gold.fact_sales")
    persisted_cust = spark.table("gold.dim_customer")
    persisted_date = spark.table("gold.dim_date")

    fk_checks = [
        ("fk_customer", persisted_fact, "customer_id", persisted_cust, "customer_id"),
        ("fk_product_sk", persisted_fact, "product_sk", persisted_dim_product, "product_sk"),
        ("fk_order_date", persisted_fact, "order_date_key", persisted_date, "date_key"),
        ("fk_due_date", persisted_fact.filter(F.col("due_date_key").isNotNull()), "due_date_key", persisted_date, "date_key"),
        ("fk_ship_date", persisted_fact.filter(F.col("ship_date_key").isNotNull()), "ship_date_key", persisted_date, "date_key"),
    ]
    fact_cnt = persisted_fact.count()
    for rule_name, f_df, f_col, d_df, d_col in fk_checks:
        unmatched = f_df.alias("f").join(d_df.alias("d"), F.col(f"f.{f_col}") == F.col(f"d.{d_col}"), "left_anti").count()
        if unmatched > 0:
            fail_critical("gold", "fact_sales", rule_name, fact_cnt, unmatched, f"{unmatched} unmatched rows on {f_col}.")
        log_dq("gold", "fact_sales", rule_name, "CRITICAL", fact_cnt, 0, "PASSED")

    s_tot = persisted_silver.agg(F.count("*").alias("cnt"), F.sum("order_quantity").alias("qty"), F.round(F.sum("line_total"), 2).alias("sales")).first()
    g_tot = persisted_fact.agg(F.count("*").alias("cnt"), F.sum("order_quantity").alias("qty"), F.round(F.sum("line_total"), 2).alias("sales")).first()
    if s_tot["cnt"] != g_tot["cnt"] or s_tot["qty"] != g_tot["qty"] or s_tot["sales"] != g_tot["sales"]:
        fail_critical(
            "gold",
            "fact_sales",
            "silver_to_gold_reconciliation",
            s_tot["cnt"],
            abs(int(s_tot["cnt"]) - int(g_tot["cnt"])),
            f"Mismatch silver={s_tot.asDict()} vs gold={g_tot.asDict()}",
        )
    log_dq("gold", "fact_sales", "silver_to_gold_reconciliation", "CRITICAL", g_tot["cnt"], 0, "PASSED", f"sales={g_tot['sales']}, qty={g_tot['qty']}")

    # ------------------------------------------------------------
    # 7. Advance watermarks, drop legacy gold.dax if requested, Optimize & Vacuum
    # ------------------------------------------------------------
    upsert_watermarks(list(bronze_max_wm.items()))

    if drop_dax_flag:
        spark.sql("DROP TABLE IF EXISTS gold.dax")

    optimize_targets = [
        ("silver.sales", "ZORDER BY (order_date, sales_order_id)"),
        ("gold.fact_sales", "ZORDER BY (order_date_key, customer_id, product_sk)"),
        ("gold.dim_product", "ZORDER BY (product_id, is_current)"),
        ("gold.dim_customer", "ZORDER BY (customer_id)"),
        ("gold.dim_date", ""),
    ]
    for tbl, zorder in optimize_targets:
        spark.sql(f"OPTIMIZE {tbl} {zorder}".strip())
        spark.sql(f"VACUUM {tbl} RETAIN {vacuum_hours_val} HOURS")

    summary = {
        "status": "Succeeded",
        "run_id": run_id,
        "run_mode": run_mode_norm,
        "candidate_sales_rows": int(candidate_count),
        "merged_silver_rows": int(merged_silver_count),
        "quarantined_rows": int(quarantined_count),
        "scd2_product_changes": int(scd2_changes),
        "gold_fact_rows": int(g_tot["cnt"]),
        "gold_total_quantity": int(g_tot["qty"] or 0),
        "gold_total_sales": float(g_tot["sales"] or 0),
    }
    print(json.dumps(summary, indent=2))
finally:
    flush_dq_results()

notebookutils.notebook.exit(json.dumps(summary))
'''

payload = {
    "definition": {
        "format": "fabricGitSource",
        "parts": [
            {
                "path": "notebook-content.py",
                "payload": base64.b64encode(nb_source.encode("utf-8")).decode("utf-8"),
                "payloadType": "InlineBase64",
            },
            {
                "path": ".platform",
                "payload": parts[".platform"],
                "payloadType": "InlineBase64",
            },
        ],
    }
}

upd = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/notebooks/{nb_id}/updateDefinition?updateMetadata=true",
    headers=headers,
    json=payload,
)
if not upd.ok:
    print("BŁĄD updateDefinition:", upd.status_code, upd.text)
    upd.raise_for_status()
wait_lro(upd)
print("TransformAdventureWorks updateDefinition: Succeeded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time, requests
from pyspark.sql import functions as F

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
nb_id = "32c794a2-da0b-489c-b972-55383831f0c8"
lh_id = "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
headers = {
    "Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}",
    "Content-Type": "application/json",
}

def run_notebook(label, mode="incremental"):
    body = {"executionData": {"parameters": {"run_mode": {"value": mode, "type": "string"}}}}
    r = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items/{nb_id}/jobs/instances?jobType=RunNotebook",
        headers=headers,
        json=body,
    )
    r.raise_for_status()
    job_url = r.headers["Location"]
    while True:
        time.sleep(8)
        st = requests.get(job_url, headers=headers).json()
        print(f"{label} status:", st.get("status"))
        if st.get("status") in ("Completed", "Failed", "Cancelled", "Deduped"):
            if st["status"] != "Completed":
                raise RuntimeError(f"{label} failed: {st}")
            break

run_notebook("Run 1 (init/upgrade)", "incremental")
run_notebook("Run 2 (idempotency)", "incremental")

base = f"abfss://{ws_id}@onelake.dfs.fabric.microsoft.com/{lh_id}/Tables"

print("\n=== meta.watermarks ===")
spark.read.format("delta").load(f"{base}/meta/watermarks").orderBy("source_table").show(truncate=False)

print("=== meta.dq_results (ostatnie 20) ===")
spark.read.format("delta").load(f"{base}/meta/dq_results").orderBy(F.col("executed_at").desc()).select(
    "executed_at", "layer", "table_name", "rule_name", "severity", "total_rows", "failed_rows", "status", "details"
).show(20, truncate=False)

dp = spark.read.format("delta").load(f"{base}/gold/dim_product")
print(f"=== gold.dim_product: total={dp.count()}, current={dp.filter('is_current = true').count()} ===")
dp.select("product_sk", "product_id", "product_name", "list_price", "effective_from", "effective_to", "is_current").orderBy("product_sk").show(5, truncate=False)

fs = spark.read.format("delta").load(f"{base}/gold/fact_sales")
fs.agg(
    F.count("*").alias("rows"),
    F.sum(F.when(F.col("product_sk").isNull(), 1).otherwise(0)).alias("null_product_sk"),
    F.sum("order_quantity").alias("total_qty"),
    F.round(F.sum("line_total"), 2).alias("total_sales"),
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
lh_id = "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
base = f"abfss://{ws_id}@onelake.dfs.fabric.microsoft.com/{lh_id}/Tables"

print("=== meta.watermarks ===")
spark.read.format("delta").load(f"{base}/meta/watermarks").orderBy("source_table").show(truncate=False)

print("=== meta.dq_results (wszystkie wiersze, najnowsze na górze) ===")
spark.read.format("delta").load(f"{base}/meta/dq_results").orderBy(
    F.col("executed_at").desc()
).select("run_id", "executed_at", "layer", "table_name", "rule_name", "total_rows", "failed_rows", "status", "details").show(40, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, time, requests
from pyspark.sql import functions as F

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
nb_id = "32c794a2-da0b-489c-b972-55383831f0c8"
lh_id = "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
headers = {
    "Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}",
    "Content-Type": "application/json",
}

def wait_lro(resp):
    if resp.status_code != 202:
        resp.raise_for_status()
        return resp
    op_url = resp.headers["Location"]
    while True:
        time.sleep(int(resp.headers.get("Retry-After", 2)))
        poll = requests.get(op_url, headers=headers).json()
        if poll.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if poll["status"] != "Succeeded":
                raise RuntimeError(poll)
            return requests.get(f"{op_url}/result", headers=headers)

# 1. Pobierz i załataj definicję notatnika
r = wait_lro(requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/notebooks/{nb_id}/getDefinition",
    headers=headers,
))
parts = {p["path"]: p["payload"] for p in r.json()["definition"]["parts"]}
src = base64.b64decode(parts["notebook-content.py"]).decode("utf-8")

old1 = "    candidate_count = sales_candidate.count()\n    quarantined_count = 0\n    merged_silver_count = 0"
new1 = old1 + "\n    valid_silver = None"
old2 = "    silver_for_fact = persisted_silver if full_silver_rebuild else valid_silver\n    if full_silver_rebuild or candidate_count > 0:"
new2 = "    silver_for_fact = persisted_silver if full_silver_rebuild else valid_silver\n    if (full_silver_rebuild or merged_silver_count > 0) and silver_for_fact is not None:"

assert old1 in src and old2 in src, "Nie znaleziono oczekiwanych fragmentów do załatania."
src = src.replace(old1, new1, 1).replace(old2, new2, 1)

upd = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/notebooks/{nb_id}/updateDefinition?updateMetadata=true",
    headers=headers,
    json={
        "definition": {
            "format": "fabricGitSource",
            "parts": [
                {"path": "notebook-content.py", "payload": base64.b64encode(src.encode("utf-8")).decode("utf-8"), "payloadType": "InlineBase64"},
                {"path": ".platform", "payload": parts[".platform"], "payloadType": "InlineBase64"},
            ],
        }
    },
)
wait_lro(upd)
print("Patch updateDefinition: Succeeded")

# 2. Uruchom test idempotentności
run = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items/{nb_id}/jobs/instances?jobType=RunNotebook",
    headers=headers,
    json={"executionData": {"parameters": {"run_mode": {"value": "incremental", "type": "string"}}}},
)
run.raise_for_status()
job_url = run.headers["Location"]
while True:
    time.sleep(8)
    st = requests.get(job_url, headers=headers).json()
    print("Run status:", st.get("status"))
    if st.get("status") in ("Completed", "Failed", "Cancelled", "Deduped"):
        if st["status"] != "Completed":
            raise RuntimeError(f"Run failed: {st}")
        break

# 3. Weryfikacja tabel
base = f"abfss://{ws_id}@onelake.dfs.fabric.microsoft.com/{lh_id}/Tables"
print("\n=== meta.watermarks ===")
spark.read.format("delta").load(f"{base}/meta/watermarks").orderBy("source_table").show(truncate=False)

dp = spark.read.format("delta").load(f"{base}/gold/dim_product")
print(f"=== gold.dim_product: total={dp.count()}, current={dp.filter('is_current = true').count()} ===")
dp.select("product_sk", "product_id", "product_name", "list_price", "effective_from", "effective_to", "is_current").orderBy("product_sk").show(5, truncate=False)

fs = spark.read.format("delta").load(f"{base}/gold/fact_sales")
fs.agg(
    F.count("*").alias("rows"),
    F.sum(F.when(F.col("product_sk").isNull(), 1).otherwise(0)).alias("null_product_sk"),
    F.sum("order_quantity").alias("total_qty"),
    F.round(F.sum("line_total"), 2).alias("total_sales"),
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests

headers = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}"}
r = requests.get("https://api.fabric.microsoft.com/v1/connections", headers=headers)
r.raise_for_status()

for c in r.json().get("value", []):
    cd = c.get("connectionDetails", {})
    print(f"{c['id']} | {c.get('displayName')} | {cd.get('type')} | {cd.get('path')}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
copy_job_id = "06d97273-bce7-434d-8467-6ffdf2a58a27"
nb_id = "32c794a2-da0b-489c-b972-55383831f0c8"
sm_id = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
pbi_conn_id = "c5149b73-8636-4c15-854c-8d991364fbe7"
copy_conn_id = "0048a0dd-14e3-4594-8a31-3cc461bbf4ef"
pipeline_name = "RunCommerceELT"

headers = {
    "Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}",
    "Content-Type": "application/json",
}

def wait_lro(resp):
    if resp.status_code not in (201, 202):
        resp.raise_for_status()
        return resp
    if resp.status_code == 201:
        return resp
    op_url = resp.headers["Location"]
    while True:
        time.sleep(int(resp.headers.get("Retry-After", 2)))
        poll = requests.get(op_url, headers=headers).json()
        if poll.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if poll["status"] != "Succeeded":
                raise RuntimeError(f"LRO failed: {poll}")
            res = requests.get(f"{op_url}/result", headers=headers)
            return res if res.text else resp

pipeline_content = {
    "properties": {
        "parameters": {
            "run_mode": {"type": "string", "defaultValue": "incremental"},
            "drop_legacy_dax": {"type": "bool", "defaultValue": False},
        },
        "activities": [
            {
                "name": "Ingest_AdventureWorks",
                "type": "InvokeCopyJob",
                "dependsOn": [],
                "policy": {"timeout": "0.02:00:00", "retry": 1, "retryIntervalInSeconds": 30},
                "typeProperties": {
                    "workspaceId": ws_id,
                    "copyJobId": copy_job_id,
                },
                "externalReferences": {"connection": copy_conn_id},
            },
            {
                "name": "Transform_Lakehouse",
                "type": "TridentNotebook",
                "dependsOn": [{"activity": "Ingest_AdventureWorks", "dependencyConditions": ["Succeeded"]}],
                "policy": {"timeout": "0.02:00:00", "retry": 1, "retryIntervalInSeconds": 30},
                "typeProperties": {
                    "workspaceId": ws_id,
                    "notebookId": nb_id,
                    "parameters": {
                        "run_mode": {"value": {"value": "@pipeline().parameters.run_mode", "type": "Expression"}, "type": "string"},
                        "execution_id": {"value": {"value": "@pipeline().RunId", "type": "Expression"}, "type": "string"},
                        "drop_legacy_dax": {"value": {"value": "@pipeline().parameters.drop_legacy_dax", "type": "Expression"}, "type": "bool"},
                    },
                },
            },
            {
                "name": "Refresh_SemanticModel",
                "type": "PBISemanticModelRefresh",
                "dependsOn": [{"activity": "Transform_Lakehouse", "dependencyConditions": ["Succeeded"]}],
                "policy": {"timeout": "0.01:00:00", "retry": 1, "retryIntervalInSeconds": 30},
                "typeProperties": {
                    "method": "POST",
                    "groupId": ws_id,
                    "datasetId": sm_id,
                    "type": "Full",
                    "commitMode": "transactional",
                    "waitOnCompletion": True,
                    "operationType": "RefreshDataset",
                },
                "externalReferences": {"connection": pbi_conn_id},
            },
            {
                "name": "Handle_Pipeline_Failure",
                "type": "Fail",
                "dependsOn": [{"activity": "Refresh_SemanticModel", "dependencyConditions": ["Failed", "Skipped"]}],
                "typeProperties": {
                    "errorCode": "ELT_PIPELINE_FAILED",
                    "message": {
                        "value": "@concat('Pipeline ', pipeline().Pipeline, ' failed during run ', pipeline().RunId)",
                        "type": "Expression",
                    },
                },
            },
        ],
    }
}

platform_json = {
    "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
    "metadata": {"type": "DataPipeline", "displayName": pipeline_name},
    "config": {"version": "2.0", "logicalId": "00000000-0000-0000-0000-000000000000"},
}

parts = [
    {
        "path": "pipeline-content.json",
        "payload": base64.b64encode(json.dumps(pipeline_content, indent=2).encode("utf-8")).decode("utf-8"),
        "payloadType": "InlineBase64",
    },
    {
        "path": ".platform",
        "payload": base64.b64encode(json.dumps(platform_json, indent=2).encode("utf-8")).decode("utf-8"),
        "payloadType": "InlineBase64",
    },
]

# Sprawdź czy pipeline już istnieje
items = requests.get(f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items?type=DataPipeline", headers=headers).json().get("value", [])
existing = next((x for x in items if x["displayName"] == pipeline_name), None)

if existing:
    pipeline_id = existing["id"]
    upd = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/dataPipelines/{pipeline_id}/updateDefinition",
        headers=headers,
        json={"definition": {"parts": parts}},
    )
    if not upd.ok:
        print("BŁĄD updateDefinition:", upd.status_code, upd.text)
        upd.raise_for_status()
    wait_lro(upd)
    print(f"Zaktualizowano DataPipeline '{pipeline_name}': {pipeline_id}")
else:
    crt = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/dataPipelines",
        headers=headers,
        json={"displayName": pipeline_name, "description": "End-to-end AdventureWorks ELT orchestration", "definition": {"parts": parts}},
    )
    if not crt.ok:
        print("BŁĄD create DataPipeline:", crt.status_code, crt.text)
        crt.raise_for_status()
    res = wait_lro(crt)
    pipeline_id = res.json()["id"] if res.text else next(
        x["id"] for x in requests.get(f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items?type=DataPipeline", headers=headers).json()["value"]
        if x["displayName"] == pipeline_name
    )
    print(f"Utworzono DataPipeline '{pipeline_name}': {pipeline_id}")

# Dodaj harmonogram dzienny (jeśli brak)
sched_url = f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items/{pipeline_id}/jobs/Pipeline/schedules"
existing_scheds = requests.get(sched_url, headers=headers)
if existing_scheds.ok and existing_scheds.json().get("value"):
    print("Harmonogram już istnieje:", existing_scheds.json()["value"][0]["id"])
else:
    sched_payload = {
        "enabled": True,
        "configuration": {
            "startDateTime": "2026-12-06T00:00:00Z",
            "endDateTime": "2027-12-31T23:59:59Z",
            "localTimeZoneId": "Central European Standard Time",
            "type": "Daily",
            "times": ["06:00"],
        },
    }
    sc = requests.post(sched_url, headers=headers, json=sched_payload)
    print("Schedule status:", sc.status_code, sc.text[:300])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time, requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
pipeline_id = "3f3ba3d6-888b-47de-8fb4-4bd50136fa02"
headers = {
    "Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}",
    "Content-Type": "application/json",
}

run = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items/{pipeline_id}/jobs/instances?jobType=Pipeline",
    headers=headers,
    json={"executionData": {"parameters": {"run_mode": "incremental", "drop_legacy_dax": False}}},
)
run.raise_for_status()
job_url = run.headers["Location"]

while True:
    time.sleep(10)
    st = requests.get(job_url, headers=headers).json()
    print("Pipeline status:", st.get("status"))
    if st.get("status") in ("Completed", "Failed", "Cancelled", "Deduped"):
        if st["status"] != "Completed":
            raise RuntimeError(f"Pipeline failed: {st}")
        print("Szczegóły:", st)
        break

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests

ws_id = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
copy_job_id = "06d97273-bce7-434d-8467-6ffdf2a58a27"
nb_id = "32c794a2-da0b-489c-b972-55383831f0c8"
sm_id = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
headers = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}"}

for name, item_id in [("CopyJob", copy_job_id), ("Notebook", nb_id)]:
    r = requests.get(f"https://api.fabric.microsoft.com/v1/workspaces/{ws_id}/items/{item_id}/jobs/instances", headers=headers)
    print(f"=== {name} (ostatnie 3) ===")
    for j in r.json().get("value", [])[:3]:
        print(j.get("startTimeUtc"), j.get("status"), j.get("failureReason"))

print("=== SemanticModel refreshes (ostatnie 3) ===")
r = requests.get(f"https://api.powerbi.com/v1.0/myorg/groups/{ws_id}/datasets/{sm_id}/refreshes?$top=3", headers=headers)
print("HTTP", r.status_code)
if r.ok:
    for ref in r.json().get("value", []):
        print(ref.get("startTime"), ref.get("refreshType"), ref.get("status"), ref.get("serviceExceptionJson"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time
from datetime import datetime, timedelta, timezone
import requests
import notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
PIPELINE_ID = "3f3ba3d6-888b-47de-8fb4-4bd50136fa02"
RUN_ID = "373dc38c-7f56-493a-8b0d-52010492df81"
SM_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
RUN_TEST_REFRESH = True

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

# 1. Job instance status
r_job = requests.get(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{PIPELINE_ID}/jobs/instances/{RUN_ID}",
    headers=headers,
)
print("=== 1. JOB INSTANCE ===", r_job.status_code)
print(json.dumps(r_job.json(), indent=2))

# 2. Query activity runs (wymaga lastUpdatedAfter / lastUpdatedBefore)
now = datetime.now(timezone.utc)
body = {
    "filters": [],
    "orderBy": [{"orderBy": "ActivityRunStart", "order": "DESC"}],
    "lastUpdatedAfter": (now - timedelta(days=14)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "lastUpdatedBefore": (now + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
}
r_act = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/datapipelines/pipelineruns/{RUN_ID}/queryactivityruns",
    headers=headers,
    json=body,
)
print("\n=== 2. ACTIVITY RUNS ===", r_act.status_code)
act_data = r_act.json()
for a in act_data.get("value", []):
    print(f"- {a.get('activityName')} [{a.get('activityType')}]: {a.get('status')}")
    if a.get("error"):
        print("  ERROR:", json.dumps(a["error"], indent=2))
if not act_data.get("value"):
    print(json.dumps(act_data, indent=2))

# 3. Aktualna definicja Refresh_SemanticModel w RunCommerceELT
r_def = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{PIPELINE_ID}/getDefinition",
    headers=headers,
)
if r_def.status_code == 202:
    loc = r_def.headers["Location"]
    while True:
        time.sleep(2)
        p = requests.get(loc, headers=headers)
        if p.json().get("status") in ("Succeeded", "Failed"):
            r_def = requests.get(f"{loc}/result", headers=headers)
            break
print("\n=== 3. PIPELINE ACTIVITY DEF ===", r_def.status_code)
for part in r_def.json().get("definition", {}).get("parts", []):
    if part["path"] == "pipeline-content.json":
        pl = json.loads(base64.b64decode(part["payload"]).decode("utf-8"))
        for act in pl.get("properties", {}).get("activities", []):
            if "Refresh" in act.get("name", "") or act.get("type") == "PBISemanticModelRefresh":
                print(json.dumps(act, indent=2))

# 4. Historia i opcjonalny testowy refresh CommerceSemanticModel
r_hist = requests.get(
    f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes?$top=5",
    headers=headers,
)
print("\n=== 4. SM REFRESH HISTORY ===", r_hist.status_code)
print(json.dumps(r_hist.json(), indent=2))

if RUN_TEST_REFRESH:
    r_ref = requests.post(
        f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes",
        headers=headers,
        json={"notifyOption": "NoNotification"},
    )
    print("\n=== 5. TEST POST /refreshes ===", r_ref.status_code, r_ref.text)
    if r_ref.status_code == 202:
        time.sleep(4)
        r_hist2 = requests.get(
            f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes?$top=1",
            headers=headers,
        )
        print("Latest refresh status:", json.dumps(r_hist2.json(), indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json, requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
SM_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
CONN_ID = "c5149b73-8636-4c15-854c-8d991364fbe7"

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}"}

# 1. Szczegóły obecnego połączenia PowerBIDatasets
r_conn = requests.get(f"https://api.fabric.microsoft.com/v1/connections/{CONN_ID}", headers=headers)
print("=== 1. CURRENT CONNECTION ===", r_conn.status_code)
print(json.dumps(r_conn.json(), indent=2))

# 2. Wszystkie połączenia użytkownika (filtr PowerBI / Semantic / Web)
r_all = requests.get("https://api.fabric.microsoft.com/v1/connections", headers=headers)
print("\n=== 2. EXISTING CONNECTIONS (PowerBI/Semantic/Web) ===")
for c in r_all.json().get("value", []):
    ctype = str(c.get("connectionDetails", {}).get("type", ""))
    if any(k in ctype.lower() for k in ("powerbi", "semantic", "pbi", "web", "rest", "http")):
        print(json.dumps(c, indent=2))

# 3. Obsługiwane typy połączeń (filtr PowerBI / Semantic)
r_sup = requests.get("https://api.fabric.microsoft.com/v1/connections/supportedConnectionTypes", headers=headers)
print("\n=== 3. SUPPORTED CONNECTION TYPES ===")
for t in r_sup.json().get("value", []):
    name = str(t.get("type", ""))
    if any(k in name.lower() for k in ("powerbi", "semantic", "pbi", "fabric")):
        print(json.dumps(t, indent=2))

# 4. Końcowy status testowego POST /refreshes
r_hist = requests.get(
    f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes?$top=1",
    headers=headers,
)
print("\n=== 4. TEST REFRESH RESULT ===", r_hist.status_code)
print(json.dumps(r_hist.json(), indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json, requests, notebookutils

token = notebookutils.credentials.getToken("pbi")
r = requests.get(
    "https://api.fabric.microsoft.com/v1/connections/supportedConnectionTypes",
    headers={"Authorization": f"Bearer {token}"},
)
for t in r.json().get("value", []):
    name = str(t.get("type", ""))
    if any(k in name.lower() for k in ("web", "http", "rest", "dataset", "model", "power", "pbi")):
        print(json.dumps(t, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, re
import requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
PIPELINE_ID = "3f3ba3d6-888b-47de-8fb4-4bd50136fa02"
SM_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
RPT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

def get_def(item_id):
    r = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{item_id}/getDefinition",
        headers=headers,
    )
    if r.status_code == 202:
        loc = r.headers["Location"]
        while True:
            time.sleep(2)
            p = requests.get(loc, headers=headers)
            if p.json().get("status") in ("Succeeded", "Failed"):
                r = requests.get(f"{loc}/result", headers=headers)
                break
    r.raise_for_status()
    return r.json().get("definition", {}).get("parts", [])

# 1. Nowe połączenie w Refresh_SemanticModel
for part in get_def(PIPELINE_ID):
    if part["path"] == "pipeline-content.json":
        pl = json.loads(base64.b64decode(part["payload"]).decode("utf-8"))
        for act in pl.get("properties", {}).get("activities", []):
            if act.get("name") == "Refresh_SemanticModel":
                print("=== 1. REFRESH ACTIVITY (NEW CONNECTION) ===")
                print(json.dumps(act, indent=2))

# 2. Wszystkie pliki CommerceSemanticModel
print("\n=== 2. SEMANTIC MODEL TMDL ===")
for part in sorted(get_def(SM_ID), key=lambda x: x["path"]):
    print(f"\n--- {part['path']} ---")
    print(base64.b64decode(part["payload"]).decode("utf-8"))

# 3. Odwołania do pól w CommerceSalesReport
print("\n=== 3. REPORT FIELD REFERENCES ===")
rpt_parts = get_def(RPT_ID)
print("Parts:", [p["path"] for p in rpt_parts])
refs = set()
def walk(obj):
    if isinstance(obj, dict):
        if "Column" in obj and isinstance(obj["Column"], dict):
            e = obj["Column"].get("Expression", {}).get("SourceRef", {}).get("Entity")
            p = obj["Column"].get("Property")
            if e or p: refs.add(("Column", str(e), str(p)))
        if "Measure" in obj and isinstance(obj["Measure"], dict):
            e = obj["Measure"].get("Expression", {}).get("SourceRef", {}).get("Entity")
            p = obj["Measure"].get("Property")
            if e or p: refs.add(("Measure", str(e), str(p)))
        if "HierarchyLevel" in obj and isinstance(obj["HierarchyLevel"], dict):
            h = obj["HierarchyLevel"]
            refs.add(("Hierarchy", str(h), ""))
        for v in obj.values():
            walk(v)
    elif isinstance(obj, list):
        for v in obj:
            walk(v)

for part in rpt_parts:
    if part["path"].endswith(".json"):
        txt = base64.b64decode(part["payload"]).decode("utf-8")
        try:
            walk(json.loads(txt))
        except Exception:
            pass
        # także ewentualne zagnieżdżone stringi JSON (np. starszy format report.json)
        for m in re.findall(r'"Entity"\s*:\s*"([^"]+)"[^}]*"Property"\s*:\s*"([^"]+)"', txt):
            refs.add(("Regex", m[0], m[1]))

for item in sorted(refs):
    print(item)

# 4. Schematy tabel gold (jeśli Lakehouse podpięty)
print("\n=== 4. LAKEHOUSE GOLD TABLES ===")
try:
    tables = [r.tableName for r in spark.sql("SHOW TABLES IN gold").collect()]
    print("Tables:", tables)
    for t in sorted(tables):
        cols = [(r.col_name, r.data_type) for r in spark.sql(f"DESCRIBE TABLE gold.{t}").collect() if r.col_name and not r.col_name.startswith("#")]
        print(f"gold.{t}: {cols}")
except Exception as ex:
    print("Spark/Lakehouse skip:", ex)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time
import requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
LH_ID = "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
RPT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

print("=== 1. GOLD DELTA SCHEMAS (ABFSS) ===")
base_abfss = f"abfss://{WS_ID}@onelake.dfs.fabric.microsoft.com/{LH_ID}/Tables/gold"
for t in ["dim_customer", "dim_date", "dim_product", "fact_sales"]:
    df = spark.read.format("delta").load(f"{base_abfss}/{t}")
    print(f"gold.{t} (rows={df.count()}):", [(f.name, f.dataType.simpleString()) for f in df.schema.fields])
    if t == "dim_product":
        cats = [r[0] for r in df.select("product_category_name").distinct().orderBy("product_category_name").collect()]
        print("  distinct product_category_name (sample 15):", cats[:15], f"(total={len(cats)})")

print("\n=== 2. REPORT REFERENCES TO 'dax' / 'Total Sales' ===")
token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
r = requests.post(f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{RPT_ID}/getDefinition", headers=headers)
if r.status_code == 202:
    loc = r.headers["Location"]
    while True:
        time.sleep(2)
        p = requests.get(loc, headers=headers)
        if p.json().get("status") in ("Succeeded", "Failed"):
            r = requests.get(f"{loc}/result", headers=headers)
            break
for part in r.json().get("definition", {}).get("parts", []):
    if part["path"].endswith(".json"):
        txt = base64.b64decode(part["payload"]).decode("utf-8")
        if '"dax"' in txt or '"Total Sales"' in txt:
            print(f"--- {part['path']} ---")
            for i, line in enumerate(txt.splitlines(), 1):
                if any(k in line for k in ('"dax"', '"Total Sales"', '"Source"', '"Entity"', '"queryRef"', '"nativeQueryRef"')):
                    print(f"  L{i}: {line.strip()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
RPT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"
TARGETS = {"0f6912833e343e0ab588", "ab748ee501bd00e6377c", "b8e1c9a4f2d64730ab11"}

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
r = requests.post(f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{RPT_ID}/getDefinition", headers=headers)
if r.status_code == 202:
    loc = r.headers["Location"]
    while True:
        time.sleep(2)
        p = requests.get(loc, headers=headers)
        if p.json().get("status") in ("Succeeded", "Failed"):
            r = requests.get(f"{loc}/result", headers=headers)
            break

for part in r.json().get("definition", {}).get("parts", []):
    if any(t in part["path"] for t in TARGETS) and part["path"].endswith("visual.json"):
        data = json.loads(base64.b64decode(part["payload"]).decode("utf-8"))
        print(f"=== {part['path']} ===")
        print("visualType:", data.get("visual", {}).get("visualType"))
        print(json.dumps(data.get("visual", {}).get("query", {}), indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, uuid
import requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
SM_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
RPT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

def lro_or_raise(r, label):
    if r.status_code in (200, 201):
        return r
    if r.status_code == 202:
        loc = r.headers.get("Location")
        if not loc:
            return r
        while True:
            time.sleep(2)
            p = requests.get(loc, headers=headers)
            p.raise_for_status()
            st = p.json().get("status")
            if st == "Succeeded":
                res = requests.get(f"{loc}/result", headers=headers)
                return res if res.status_code == 200 else p
            if st == "Failed":
                raise RuntimeError(f"{label} failed: {json.dumps(p.json(), indent=2)}")
    raise RuntimeError(f"{label} HTTP {r.status_code}: {r.text}")

def get_def(item_id):
    r = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{item_id}/getDefinition",
        headers=headers,
    )
    r = lro_or_raise(r, f"getDefinition({item_id})")
    return r.json().get("definition", {}).get("parts", [])

def update_def(item_id, parts, update_metadata=False):
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{item_id}/updateDefinition"
    if update_metadata:
        url += "?updateMetadata=true"
    r = requests.post(url, headers=headers, json={"definition": {"parts": parts}})
    lro_or_raise(r, f"updateDefinition({item_id})")
    print(f"OK: updateDefinition({item_id})")

def b64(text):
    return base64.b64encode(text.encode("utf-8")).decode("utf-8")

def new_guid():
    return str(uuid.uuid4())

# --- 1. Pobierz bazowe części modelu ---
sm_parts_raw = {p["path"]: p for p in get_def(SM_ID)}
keep_paths = [".platform", "definition.pbism", "definition/database.tmdl", "definition/expressions.tmdl"]
new_sm_parts = [
    {"path": p, "payload": sm_parts_raw[p]["payload"], "payloadType": "InlineBase64"}
    for p in keep_paths
]

model_tmdl = """model Model
\tculture: en-US
\tdefaultPowerBIDataSourceVersion: powerBI_V3
\tsourceQueryCulture: en-US
\tdiscourageImplicitMeasures
\tdirectLakeBehavior: directLakeOnly
\tdataAccessOptions
\t\tlegacyRedirects
\t\treturnErrorValuesAsNull

annotation __PBI_TimeIntelligenceEnabled = 0

annotation PBI_QueryOrder = ["DirectLake - CommerceLakehouse"]

annotation PBI_ProTooling = ["DirectLakeOnOneLakeInWeb","WebModelingEdit","TMDLView_Desktop","DaxQueryView_Desktop"]

ref table dim_customer
ref table dim_date
ref table dim_product
ref table fact_sales
ref table _Measures
ref table 'Time Intelligence'

ref role 'Category - Accessories'
ref role 'Category - Components'
"""

relationships_tmdl = """relationship 938d9f3e-1f3c-5348-9d15-87d3ef8e4d04
\tfromColumn: fact_sales.customer_id
\ttoColumn: dim_customer.customer_id

relationship 2035c145-c40b-486e-f995-918d3893c076
\tfromColumn: fact_sales.product_sk
\ttoColumn: dim_product.product_sk

relationship b6ec33c2-c519-6543-baa6-9dad92e3976a
\tfromColumn: fact_sales.order_date_key
\ttoColumn: dim_date.date_key

relationship 1a9f9724-9467-775e-af7b-f2294eaafd1e
\tisActive: false
\tfromColumn: fact_sales.due_date_key
\ttoColumn: dim_date.date_key

relationship ac80fe50-ea7c-cd35-333e-acf3b068f6ca
\tisActive: false
\tfromColumn: fact_sales.ship_date_key
\ttoColumn: dim_date.date_key
"""

dim_customer_tmdl = """/// Customer dimension sourced from AdventureWorksLT gold.dim_customer.
table dim_customer
\tlineageTag: 7c9113c6-f268-4f42-aa29-a732a4632ff6
\tsourceLineageTag: [gold].[dim_customer]

\t/// Surrogate/business identifier of the customer.
\tcolumn customer_id
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: fbf7a6bf-3e2e-4e81-bde8-2f16b0e22a80
\t\tsourceLineageTag: customer_id
\t\tsummarizeBy: none
\t\tsourceColumn: customer_id

\t\tannotation SummarizationSetBy = Automatic

\t/// Full display name of the customer.
\tcolumn customer_name
\t\tdataType: string
\t\tlineageTag: 5af47b86-8b6b-4e37-a683-16a8e3b2a369
\t\tsourceLineageTag: customer_name
\t\tsummarizeBy: none
\t\tsourceColumn: customer_name

\t\tannotation SummarizationSetBy = Automatic

\t/// Company or reseller account name associated with the customer.
\tcolumn company_name
\t\tdataType: string
\t\tlineageTag: b1eb2201-5d08-4125-b2cf-7ee81fe156a3
\t\tsourceLineageTag: company_name
\t\tsummarizeBy: none
\t\tsourceColumn: company_name

\t\tannotation SummarizationSetBy = Automatic

\tpartition dim_customer = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_customer
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - CommerceLakehouse'
"""

dim_date_tmdl = """/// Calendar date dimension marked as a Date Table (keyed on full_date).
table dim_date
\tlineageTag: 6145b245-807f-4839-bb49-4bcf758ac563
\tsourceLineageTag: [gold].[dim_date]
\tdataCategory: Time

\t/// Integer surrogate date key in YYYYMMDD format.
\tcolumn date_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: 67c98a5f-6190-4bff-a2ab-f3407d54f1bc
\t\tsourceLineageTag: date_key
\t\tsummarizeBy: none
\t\tsourceColumn: date_key

\t\tannotation SummarizationSetBy = Automatic

\t/// Calendar date value used for time intelligence calculations.
\tcolumn full_date
\t\tdataType: dateTime
\t\tisKey
\t\tformatString: yyyy-MM-dd
\t\tdisplayFolder: Calendar
\t\tlineageTag: 5fee5297-3f79-47c1-abb0-0708c0988012
\t\tsourceLineageTag: full_date
\t\tsummarizeBy: none
\t\tsourceColumn: full_date

\t\tannotation SummarizationSetBy = Automatic

\t/// Four-digit calendar year.
\tcolumn year
\t\tdataType: int64
\t\tformatString: 0
\t\tdisplayFolder: Calendar
\t\tlineageTag: 6a09c8bb-adc5-476a-b86d-542b0defe746
\t\tsourceLineageTag: year
\t\tsummarizeBy: none
\t\tsourceColumn: year

\t\tannotation SummarizationSetBy = Automatic

\t/// Calendar quarter number (1-4), used for sorting quarter_name.
\tcolumn quarter_number
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tdisplayFolder: Calendar
\t\tlineageTag: f124af85-9b68-4d06-9e4c-33c82624601e
\t\tsourceLineageTag: quarter_number
\t\tsummarizeBy: none
\t\tsourceColumn: quarter_number

\t\tannotation SummarizationSetBy = Automatic

\t/// Calendar quarter label (e.g. Q1).
\tcolumn quarter_name
\t\tdataType: string
\t\tdisplayFolder: Calendar
\t\tlineageTag: 59149cfb-953e-4fc8-b303-6bb996562743
\t\tsourceLineageTag: quarter_name
\t\tsummarizeBy: none
\t\tsourceColumn: quarter_name
\t\tsortByColumn: quarter_number

\t\tannotation SummarizationSetBy = Automatic

\t/// Calendar month number (1-12), used for sorting month_name.
\tcolumn month_number
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tdisplayFolder: Calendar
\t\tlineageTag: 88571690-5524-49e1-800c-aae3bf99dbff
\t\tsourceLineageTag: month_number
\t\tsummarizeBy: none
\t\tsourceColumn: month_number

\t\tannotation SummarizationSetBy = Automatic

\t/// Full English month name.
\tcolumn month_name
\t\tdataType: string
\t\tdisplayFolder: Calendar
\t\tlineageTag: 9de2a86e-3c0d-4e79-9db2-4e683a79883f
\t\tsourceLineageTag: month_name
\t\tsummarizeBy: none
\t\tsourceColumn: month_name
\t\tsortByColumn: month_number

\t\tannotation SummarizationSetBy = Automatic

\t/// Year and month label in YYYY-MM format.
\tcolumn year_month
\t\tdataType: string
\t\tdisplayFolder: Calendar
\t\tlineageTag: 196a609a-f22b-4cf3-b7bd-ebbf12749e64
\t\tsourceLineageTag: year_month
\t\tsummarizeBy: none
\t\tsourceColumn: year_month

\t\tannotation SummarizationSetBy = Automatic

\t/// ISO-style week number within the year.
\tcolumn week_of_year
\t\tdataType: int64
\t\tformatString: 0
\t\tdisplayFolder: Week & Day
\t\tlineageTag: 5066999b-d207-44fd-9075-8fdf95fb3df8
\t\tsourceLineageTag: week_of_year
\t\tsummarizeBy: none
\t\tsourceColumn: week_of_year

\t\tannotation SummarizationSetBy = Automatic

\t/// Day number within the calendar month (1-31).
\tcolumn day_of_month
\t\tdataType: int64
\t\tformatString: 0
\t\tdisplayFolder: Week & Day
\t\tlineageTag: 22dd343f-31e4-45c0-80d6-1c4a47286a1e
\t\tsourceLineageTag: day_of_month
\t\tsummarizeBy: none
\t\tsourceColumn: day_of_month

\t\tannotation SummarizationSetBy = Automatic

\t/// Day of week number, used for sorting day_of_week_name.
\tcolumn day_of_week_number
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tdisplayFolder: Week & Day
\t\tlineageTag: 732c2e4f-84f9-4ce1-aad6-e47361cfc86e
\t\tsourceLineageTag: day_of_week_number
\t\tsummarizeBy: none
\t\tsourceColumn: day_of_week_number

\t\tannotation SummarizationSetBy = Automatic

\t/// Full name of the day of week.
\tcolumn day_of_week_name
\t\tdataType: string
\t\tdisplayFolder: Week & Day
\t\tlineageTag: e5d2cbf7-f0af-45ce-8fb3-ef4293a675a9
\t\tsourceLineageTag: day_of_week_name
\t\tsummarizeBy: none
\t\tsourceColumn: day_of_week_name
\t\tsortByColumn: day_of_week_number

\t\tannotation SummarizationSetBy = Automatic

\t/// Flag indicating whether the date falls on Saturday or Sunday.
\tcolumn is_weekend
\t\tdataType: boolean
\t\tformatString: \"\"\"TRUE\"\";\"\"TRUE\"\";\"\"FALSE\"\"\"
\t\tdisplayFolder: Week & Day
\t\tlineageTag: e691e474-2aa9-4851-9575-41595c743549
\t\tsourceLineageTag: is_weekend
\t\tsummarizeBy: none
\t\tsourceColumn: is_weekend

\t\tannotation SummarizationSetBy = Automatic

\tpartition dim_date = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_date
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - CommerceLakehouse'
"""

dim_product_tmdl = f"""/// Product SCD Type 2 dimension sourced from gold.dim_product.
table dim_product
\tlineageTag: 35284719-bd51-4300-82e7-49f745dda646
\tsourceLineageTag: [gold].[dim_product]

\t/// SCD Type 2 surrogate key linking fact_sales to the historical version of a product.
\tcolumn product_sk
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: {new_guid()}
\t\tsourceLineageTag: product_sk
\t\tsummarizeBy: none
\t\tsourceColumn: product_sk

\t\tannotation SummarizationSetBy = Automatic

\t/// Natural business identifier of the product from AdventureWorksLT.
\tcolumn product_id
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: 2df3e7ae-ea17-4476-8bd6-155cbd18071b
\t\tsourceLineageTag: product_id
\t\tsummarizeBy: none
\t\tsourceColumn: product_id

\t\tannotation SummarizationSetBy = Automatic

\t/// Display name of the product.
\tcolumn product_name
\t\tdataType: string
\t\tlineageTag: 66c330e8-753c-4471-9f17-4dc25c8a912c
\t\tsourceLineageTag: product_name
\t\tsummarizeBy: none
\t\tsourceColumn: product_name

\t\tannotation SummarizationSetBy = Automatic

\t/// Unique SKU / product code.
\tcolumn product_number
\t\tdataType: string
\t\tlineageTag: 209b9ee3-90f3-4715-a0a0-d9c774e7a513
\t\tsourceLineageTag: product_number
\t\tsummarizeBy: none
\t\tsourceColumn: product_number

\t\tannotation SummarizationSetBy = Automatic

\t/// Product color ('Not Specified' when NULL in source).
\tcolumn product_color
\t\tdataType: string
\t\tlineageTag: 6593f403-bc5d-490e-9518-0bba2d5499ef
\t\tsourceLineageTag: product_color
\t\tsummarizeBy: none
\t\tsourceColumn: product_color

\t\tannotation SummarizationSetBy = Automatic

\t/// Numeric identifier of the product category.
\tcolumn product_category_id
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: b5fce31d-191d-4dc7-bea1-e1c4cb024957
\t\tsourceLineageTag: product_category_id
\t\tsummarizeBy: none
\t\tsourceColumn: product_category_id

\t\tannotation SummarizationSetBy = Automatic

\t/// Product category name.
\tcolumn product_category_name
\t\tdataType: string
\t\tlineageTag: dbdcb340-3f9d-4480-8a30-dbb1276260e4
\t\tsourceLineageTag: product_category_name
\t\tsummarizeBy: none
\t\tsourceColumn: product_category_name

\t\tannotation SummarizationSetBy = Automatic

\t/// Standard manufacturing or acquisition cost per unit.
\tcolumn standard_cost
\t\tdataType: decimal
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Pricing
\t\tlineageTag: {new_guid()}
\t\tsourceLineageTag: standard_cost
\t\tsummarizeBy: none
\t\tsourceColumn: standard_cost

\t\tannotation SummarizationSetBy = Automatic

\t/// Catalog list price per unit.
\tcolumn list_price
\t\tdataType: decimal
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Pricing
\t\tlineageTag: {new_guid()}
\t\tsourceLineageTag: list_price
\t\tsummarizeBy: none
\t\tsourceColumn: list_price

\t\tannotation SummarizationSetBy = Automatic

\t/// SCD Type 2 version start timestamp.
\tcolumn effective_from
\t\tdataType: dateTime
\t\tformatString: yyyy-MM-dd HH:mm:ss
\t\tdisplayFolder: SCD Type 2
\t\tlineageTag: {new_guid()}
\t\tsourceLineageTag: effective_from
\t\tsummarizeBy: none
\t\tsourceColumn: effective_from

\t\tannotation SummarizationSetBy = Automatic

\t/// SCD Type 2 version end timestamp (9999-12-31 for current version).
\tcolumn effective_to
\t\tdataType: dateTime
\t\tformatString: yyyy-MM-dd HH:mm:ss
\t\tdisplayFolder: SCD Type 2
\t\tlineageTag: {new_guid()}
\t\tsourceLineageTag: effective_to
\t\tsummarizeBy: none
\t\tsourceColumn: effective_to

\t\tannotation SummarizationSetBy = Automatic

\t/// True for the currently active SCD Type 2 version of the product.
\tcolumn is_current
\t\tdataType: boolean
\t\tformatString: \"\"\"TRUE\"\";\"\"TRUE\"\";\"\"FALSE\"\"\"
\t\tdisplayFolder: SCD Type 2
\t\tlineageTag: {new_guid()}
\t\tsourceLineageTag: is_current
\t\tsummarizeBy: none
\t\tsourceColumn: is_current

\t\tannotation SummarizationSetBy = Automatic

\tpartition dim_product = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: dim_product
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - CommerceLakehouse'
"""

fact_sales_tmdl = f"""/// Order-line grain sales fact table sourced from gold.fact_sales.
table fact_sales
\tlineageTag: 457ce9fe-0d2a-46ca-91d9-c6db8b35ace0
\tsourceLineageTag: [gold].[fact_sales]

\t/// Unique sales order line identifier.
\tcolumn sales_order_detail_id
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: cf493402-bde2-4c6a-a5aa-155cafe0d250
\t\tsourceLineageTag: sales_order_detail_id
\t\tsummarizeBy: none
\t\tsourceColumn: sales_order_detail_id

\t\tannotation SummarizationSetBy = Automatic

\t/// Sales order header identifier.
\tcolumn sales_order_id
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: eb6cc28c-6586-4d2c-8953-36c7e2130d53
\t\tsourceLineageTag: sales_order_id
\t\tsummarizeBy: none
\t\tsourceColumn: sales_order_id

\t\tannotation SummarizationSetBy = Automatic

\t/// Foreign key to dim_date for order date (active relationship).
\tcolumn order_date_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: e75adf71-65ad-4b23-be3e-505705539f6d
\t\tsourceLineageTag: order_date_key
\t\tsummarizeBy: none
\t\tsourceColumn: order_date_key

\t\tannotation SummarizationSetBy = Automatic

\t/// Foreign key to dim_date for due date (inactive relationship).
\tcolumn due_date_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: 350ad62d-2b0e-4c7d-a289-52ab5829554e
\t\tsourceLineageTag: due_date_key
\t\tsummarizeBy: none
\t\tsourceColumn: due_date_key

\t\tannotation SummarizationSetBy = Automatic

\t/// Foreign key to dim_date for ship date (inactive relationship).
\tcolumn ship_date_key
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: 83bd9e76-29bc-4233-ae96-32c30cac5e25
\t\tsourceLineageTag: ship_date_key
\t\tsummarizeBy: none
\t\tsourceColumn: ship_date_key

\t\tannotation SummarizationSetBy = Automatic

\t/// Foreign key to dim_customer.
\tcolumn customer_id
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: 5f60699a-85c9-4f3c-8298-a7c02b16b32c
\t\tsourceLineageTag: customer_id
\t\tsummarizeBy: none
\t\tsourceColumn: customer_id

\t\tannotation SummarizationSetBy = Automatic

\t/// Natural product business key (kept for distinct product counts across SCD2 versions).
\tcolumn product_id
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: 45c98991-3c49-4a0a-87dc-a4149c9adbee
\t\tsourceLineageTag: product_id
\t\tsummarizeBy: none
\t\tsourceColumn: product_id

\t\tannotation SummarizationSetBy = Automatic

\t/// SCD Type 2 surrogate key referencing dim_product[product_sk].
\tcolumn product_sk
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: {new_guid()}
\t\tsourceLineageTag: product_sk
\t\tsummarizeBy: none
\t\tsourceColumn: product_sk

\t\tannotation SummarizationSetBy = Automatic

\t/// AdventureWorks order status code.
\tcolumn order_status
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: 420e3f67-e821-4ea9-824c-3c0c74761a40
\t\tsourceLineageTag: order_status
\t\tsummarizeBy: none
\t\tsourceColumn: order_status

\t\tannotation SummarizationSetBy = Automatic

\t/// Number of units ordered on the line.
\tcolumn order_quantity
\t\tdataType: int64
\t\tisHidden
\t\tformatString: #,0
\t\tlineageTag: 71237f3f-cbc0-4675-aef0-40217ff2fe34
\t\tsourceLineageTag: order_quantity
\t\tsummarizeBy: none
\t\tsourceColumn: order_quantity

\t\tannotation SummarizationSetBy = Automatic

\t/// Selling price per unit before line discount.
\tcolumn unit_price
\t\tdataType: decimal
\t\tisHidden
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tlineageTag: 6b2b310c-e7c3-4ffa-a53f-1f4b6f36ea06
\t\tsourceLineageTag: unit_price
\t\tsummarizeBy: none
\t\tsourceColumn: unit_price

\t\tannotation SummarizationSetBy = Automatic

\t/// Fractional discount applied to the unit price.
\tcolumn unit_price_discount
\t\tdataType: decimal
\t\tisHidden
\t\tformatString: 0.00%
\t\tlineageTag: fb5a2ce5-b4fe-42a2-9225-9db031277f79
\t\tsourceLineageTag: unit_price_discount
\t\tsummarizeBy: none
\t\tsourceColumn: unit_price_discount

\t\tannotation SummarizationSetBy = Automatic

\t/// Net line revenue in decimal(18,2) precision after discount.
\tcolumn line_total
\t\tdataType: decimal
\t\tisHidden
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tlineageTag: 82240067-db78-4281-804a-78f7aee7f875
\t\tsourceLineageTag: line_total
\t\tsummarizeBy: none
\t\tsourceColumn: line_total

\t\tannotation SummarizationSetBy = Automatic

\tpartition fact_sales = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: fact_sales
\t\t\tschemaName: gold
\t\t\texpressionSource: 'DirectLake - CommerceLakehouse'
"""

measures_tmdl = f"""/// Dedicated measure table holding all business KPIs and alternate-date DAX measures.
table _Measures
\tlineageTag: {new_guid()}

\t/// Total net sales revenue across all order lines (after discounts).
\tmeasure 'Total Sales' = SUM(fact_sales[line_total])
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Sales
\t\tlineageTag: 2b6c993a-8a1e-4564-8b77-8815e85005f9

\t/// Total number of units sold across all order lines.
\tmeasure 'Total Quantity' = SUM(fact_sales[order_quantity])
\t\tformatString: #,0
\t\tdisplayFolder: Sales
\t\tlineageTag: 4c64e8cd-237e-4284-b4e5-957d7a4dd5b6

\t/// Distinct count of sales orders.
\tmeasure 'Total Orders' = DISTINCTCOUNT(fact_sales[sales_order_id])
\t\tformatString: #,0
\t\tdisplayFolder: Counts
\t\tlineageTag: c4166150-4278-4626-9e33-5944fa25ccd1

\t/// Total count of sales order detail lines.
\tmeasure 'Sales Lines' = COUNTROWS(fact_sales)
\t\tformatString: #,0
\t\tdisplayFolder: Counts
\t\tlineageTag: f2691323-06fc-491f-8bc5-2658680a8fe1

\t/// Distinct count of purchasing customers.
\tmeasure Customers = DISTINCTCOUNT(fact_sales[customer_id])
\t\tformatString: #,0
\t\tdisplayFolder: Counts
\t\tlineageTag: cd1aeeba-a305-4576-93b0-1dc134c4faef

\t/// Distinct count of unique products sold (by business product_id).
\tmeasure 'Products Sold' = DISTINCTCOUNT(fact_sales[product_id])
\t\tformatString: #,0
\t\tdisplayFolder: Counts
\t\tlineageTag: 45e0d9da-1779-46f9-95f0-44b6edb15f09

\t/// Distinct count of current catalog products in dim_product.
\tmeasure 'Total Products' = CALCULATE(DISTINCTCOUNT(dim_product[product_id]), dim_product[is_current] = TRUE())
\t\tformatString: #,0
\t\tdisplayFolder: Counts
\t\tlineageTag: {new_guid()}

\t/// Distinct count of product categories in dim_product.
\tmeasure 'Total Categories' = DISTINCTCOUNT(dim_product[product_category_id])
\t\tformatString: #,0
\t\tdisplayFolder: Counts
\t\tlineageTag: {new_guid()}

\t/// Average net revenue per sales order.
\tmeasure 'Average Order Value' = DIVIDE([Total Sales], [Total Orders])
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Averages
\t\tlineageTag: f19dd01f-4b6b-45a1-aff1-02358b09eb6b

\t/// Average net revenue per order detail line.
\tmeasure 'Average Sales Line Value' = DIVIDE([Total Sales], [Sales Lines])
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Averages
\t\tlineageTag: ed12bcce-2261-47c7-9883-2196419dafcd

\t/// Quantity-weighted average selling price before discount.
\tmeasure 'Average Unit Price' = DIVIDE(SUMX(fact_sales, fact_sales[unit_price] * fact_sales[order_quantity]), [Total Quantity])
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Averages
\t\tlineageTag: e6942781-08ef-4ead-bac3-9b529fc48d68

\t/// Gross revenue before line-level discounts.
\tmeasure 'Gross Sales Before Discount' = SUMX(fact_sales, fact_sales[order_quantity] * fact_sales[unit_price])
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Discounts
\t\tlineageTag: 2a4e6b79-19bc-4605-9ffd-882cbb9a2e5c

\t/// Total discount value granted (Gross Sales Before Discount minus Total Sales).
\tmeasure 'Discount Amount' = [Gross Sales Before Discount] - [Total Sales]
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Discounts
\t\tlineageTag: b7820699-2435-43b3-85f6-095e4df045cf

\t/// Share of gross sales granted as discounts.
\tmeasure 'Discount Percentage' = DIVIDE([Discount Amount], [Gross Sales Before Discount])
\t\tformatString: 0.00%
\t\tdisplayFolder: Discounts
\t\tlineageTag: 5f9f2233-1dda-439c-a638-11fbe8050285

\t/// Total net sales evaluated on order due date via inactive relationship.
\tmeasure 'Sales by Due Date' = CALCULATE([Total Sales], USERELATIONSHIP(fact_sales[due_date_key], dim_date[date_key]))
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Alternate Dates
\t\tlineageTag: e26c3d62-dfae-41e3-b83e-edb07c8fd127

\t/// Total net sales evaluated on order ship date via inactive relationship.
\tmeasure 'Sales by Ship Date' = CALCULATE([Total Sales], USERELATIONSHIP(fact_sales[ship_date_key], dim_date[date_key]))
\t\tformatString: $#,0.00;($#,0.00);$#,0.00
\t\tdisplayFolder: Alternate Dates
\t\tlineageTag: b788ac5b-302f-4a67-af22-fae3f21baf3d

\t/// Distinct order count evaluated on order due date via inactive relationship.
\tmeasure 'Orders by Due Date' = CALCULATE([Total Orders], USERELATIONSHIP(fact_sales[due_date_key], dim_date[date_key]))
\t\tformatString: #,0
\t\tdisplayFolder: Alternate Dates
\t\tlineageTag: {new_guid()}

\t/// Distinct order count evaluated on order ship date via inactive relationship.
\tmeasure 'Orders by Ship Date' = CALCULATE([Total Orders], USERELATIONSHIP(fact_sales[ship_date_key], dim_date[date_key]))
\t\tformatString: #,0
\t\tdisplayFolder: Alternate Dates
\t\tlineageTag: {new_guid()}

\tcolumn _Placeholder
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: {new_guid()}
\t\tsummarizeBy: none
\t\tsourceColumn: [_Placeholder]

\t\tannotation SummarizationSetBy = Automatic

\tpartition _Measures = calculated
\t\tmode: import
\t\tsource = ROW("_Placeholder", 0)
"""

time_intel_tmdl = f"""/// Reusable Time Intelligence calculation group operating over dim_date[full_date].
table 'Time Intelligence'
\tlineageTag: {new_guid()}

\tcalculationGroup
\t\tprecedence: 1

\t\t/// Base measure value in current filter context.
\t\tcalculationItem Current = SELECTEDMEASURE()

\t\t/// Year-to-date cumulative value using dim_date[full_date].
\t\tcalculationItem YTD = CALCULATE(SELECTEDMEASURE(), DATESYTD(dim_date[full_date]))

\t\t/// Prior-year value for the same period using dim_date[full_date].
\t\tcalculationItem PY = CALCULATE(SELECTEDMEASURE(), SAMEPERIODLASTYEAR(dim_date[full_date]))

\t\t/// Absolute year-over-year variance (Current minus PY).
\t\tcalculationItem YoY =
\t\t\t\tVAR _Current = SELECTEDMEASURE()
\t\t\t\tVAR _PY = CALCULATE(SELECTEDMEASURE(), SAMEPERIODLASTYEAR(dim_date[full_date]))
\t\t\t\tRETURN
\t\t\t\t\tIF(NOT ISBLANK(_PY), _Current - _PY)

\t\t/// Relative year-over-year percentage change ((Current - PY) / PY).
\t\tcalculationItem 'YoY %' =
\t\t\t\tVAR _Current = SELECTEDMEASURE()
\t\t\t\tVAR _PY = CALCULATE(SELECTEDMEASURE(), SAMEPERIODLASTYEAR(dim_date[full_date]))
\t\t\t\tRETURN
\t\t\t\t\tDIVIDE(_Current - _PY, _PY)

\t\t\tformatStringDefinition = "0.00%;-0.00%;0.00%"

\t/// Time calculation selector (Current, YTD, PY, YoY, YoY %).
\tcolumn 'Time Calculation'
\t\tdataType: string
\t\tlineageTag: {new_guid()}
\t\tsummarizeBy: none
\t\tsourceColumn: Name
\t\tsortByColumn: Ordinal

\t\tannotation SummarizationSetBy = Automatic

\tcolumn Ordinal
\t\tdataType: int64
\t\tisHidden
\t\tformatString: 0
\t\tlineageTag: {new_guid()}
\t\tsummarizeBy: sum
\t\tsourceColumn: Ordinal

\t\tannotation SummarizationSetBy = Automatic

\tpartition 'Time Intelligence' = calculationGroup
\t\tmode: import
"""

role_accessories_tmdl = """/// Static RLS role restricting visibility to bike accessories categories.
role 'Category - Accessories'
\tmodelPermission: read

\ttablePermission dim_product = dim_product[product_category_name] IN {"Bike Racks", "Bike Stands", "Bottles and Cages", "Cleaners", "Fenders"}
"""

role_components_tmdl = """/// Static RLS role restricting visibility to drivetrain and component categories.
role 'Category - Components'
\tmodelPermission: read

\ttablePermission dim_product = dim_product[product_category_name] IN {"Bottom Brackets", "Brakes", "Chains", "Cranksets", "Derailleurs", "Forks", "Handlebars"}
"""

new_files = {
    "definition/model.tmdl": model_tmdl,
    "definition/relationships.tmdl": relationships_tmdl,
    "definition/tables/dim_customer.tmdl": dim_customer_tmdl,
    "definition/tables/dim_date.tmdl": dim_date_tmdl,
    "definition/tables/dim_product.tmdl": dim_product_tmdl,
    "definition/tables/fact_sales.tmdl": fact_sales_tmdl,
    "definition/tables/_Measures.tmdl": measures_tmdl,
    "definition/tables/Time Intelligence.tmdl": time_intel_tmdl,
    "definition/roles/Category - Accessories.tmdl": role_accessories_tmdl,
    "definition/roles/Category - Components.tmdl": role_components_tmdl,
}
for path, content in new_files.items():
    new_sm_parts.append({"path": path, "payload": b64(content), "payloadType": "InlineBase64"})

# Wyślij atomową aktualizację modelu
update_def(SM_ID, new_sm_parts, update_metadata=True)

# --- 2. Odśwież CommerceSemanticModel ---
r_ref = requests.post(
    f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes",
    headers=headers,
    json={"notifyOption": "NoNotification"},
)
print("POST /refreshes:", r_ref.status_code)
r_ref.raise_for_status()
for _ in range(30):
    time.sleep(2)
    hist = requests.get(
        f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes?$top=1",
        headers=headers,
    ).json()["value"][0]
    if hist["status"] != "Unknown":
        print("Refresh status:", hist["status"], hist.get("serviceExceptionJson", ""))
        if hist["status"] != "Completed":
            raise RuntimeError(f"Refresh failed: {hist}")
        break

# --- 3. Zaktualizuj CommerceSalesReport: dax -> _Measures ---
rpt_parts = get_def(RPT_ID)
updated_rpt_parts = []
changed_files = []

def patch_pbir_obj(obj):
    if isinstance(obj, dict):
        if "SourceRef" in obj and isinstance(obj["SourceRef"], dict) and obj["SourceRef"].get("Entity") == "dax":
            obj["SourceRef"]["Entity"] = "_Measures"
        if isinstance(obj.get("queryRef"), str) and obj["queryRef"].startswith("dax."):
            obj["queryRef"] = "_Measures." + obj["queryRef"][4:]
        for v in obj.values():
            patch_pbir_obj(v)
    elif isinstance(obj, list):
        for v in obj:
            patch_pbir_obj(v)

for part in rpt_parts:
    if part["path"].endswith(".json"):
        raw_txt = base64.b64decode(part["payload"]).decode("utf-8")
        obj = json.loads(raw_txt)
        patch_pbir_obj(obj)
        new_txt = json.dumps(obj, indent=2)
        if '"dax"' in new_txt or '"dax.' in new_txt:
            raise RuntimeError(f"Pozostało odwołanie do dax w {part['path']}")
        if new_txt != raw_txt:
            changed_files.append(part["path"])
        updated_rpt_parts.append({"path": part["path"], "payload": b64(new_txt), "payloadType": "InlineBase64"})
    else:
        updated_rpt_parts.append({"path": part["path"], "payload": part["payload"], "payloadType": "InlineBase64"})

update_def(RPT_ID, updated_rpt_parts, update_metadata=False)
print("Patched report files:", changed_files)

# --- 4. Smoke test DAX (executeQueries) ---
dax_query = """
EVALUATE
ROW(
    "TotalSales", [_Measures].[Total Sales],
    "TotalOrders", [_Measures].[Total Orders],
    "TotalQty", [_Measures].[Total Quantity],
    "Customers", [_Measures].[Customers],
    "ProductsSold", [_Measures].[Products Sold],
    "TotalProducts", [_Measures].[Total Products],
    "SalesByShipDate", [_Measures].[Sales by Ship Date],
    "SalesByDueDate", [_Measures].[Sales by Due Date],
    "SalesYTD", CALCULATE([_Measures].[Total Sales], 'Time Intelligence'[Time Calculation] = "YTD")
)
"""
r_q = requests.post(
    f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/executeQueries",
    headers=headers,
    json={"queries": [{"query": dax_query}], "serializerSettings": {"includeNulls": True}},
)
print("executeQueries:", r_q.status_code)
print(json.dumps(r_q.json(), indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time
import requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
SM_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
RPT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

def lro_or_raise(r, label):
    if r.status_code in (200, 201):
        return r
    if r.status_code == 202:
        loc = r.headers.get("Location")
        if not loc:
            return r
        while True:
            time.sleep(2)
            p = requests.get(loc, headers=headers)
            p.raise_for_status()
            st = p.json().get("status")
            if st == "Succeeded":
                res = requests.get(f"{loc}/result", headers=headers)
                return res if res.status_code == 200 else p
            if st == "Failed":
                raise RuntimeError(f"{label} failed: {json.dumps(p.json(), indent=2)}")
    raise RuntimeError(f"{label} HTTP {r.status_code}: {r.text}")

def get_def(item_id):
    r = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{item_id}/getDefinition",
        headers=headers,
    )
    r = lro_or_raise(r, f"getDefinition({item_id})")
    return r.json().get("definition", {}).get("parts", [])

def update_def(item_id, parts):
    r = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{item_id}/updateDefinition",
        headers=headers,
        json={"definition": {"parts": parts}},
    )
    lro_or_raise(r, f"updateDefinition({item_id})")
    print(f"OK: updateDefinition({item_id})")

def b64(text):
    return base64.b64encode(text.encode("utf-8")).decode("utf-8")

def patch_pbir_obj(obj):
    if isinstance(obj, dict):
        if "SourceRef" in obj and isinstance(obj["SourceRef"], dict) and obj["SourceRef"].get("Entity") == "dax":
            obj["SourceRef"]["Entity"] = "_Measures"
        for k, v in list(obj.items()):
            if isinstance(v, str) and v.startswith("dax."):
                obj[k] = "_Measures." + v[4:]
            else:
                patch_pbir_obj(v)
    elif isinstance(obj, list):
        for v in obj:
            patch_pbir_obj(v)

def has_dax_table_ref(obj):
    if isinstance(obj, dict):
        if "SourceRef" in obj and isinstance(obj["SourceRef"], dict) and obj["SourceRef"].get("Entity") == "dax":
            return True
        for v in obj.values():
            if has_dax_table_ref(v):
                return True
    elif isinstance(obj, list):
        return any(has_dax_table_ref(v) for v in obj)
    elif isinstance(obj, str) and obj.startswith("dax."):
        return True
    return False

# --- 1. Aktualizuj CommerceSalesReport: dax -> _Measures ---
rpt_parts = get_def(RPT_ID)
updated_rpt_parts = []
changed_files = []

for part in rpt_parts:
    if part["path"].endswith(".json"):
        raw_txt = base64.b64decode(part["payload"]).decode("utf-8")
        obj = json.loads(raw_txt)
        patch_pbir_obj(obj)
        if has_dax_table_ref(obj):
            raise RuntimeError(f"Pozostało odwołanie do tabeli dax w {part['path']}")
        new_txt = json.dumps(obj, indent=2)
        if new_txt != raw_txt:
            changed_files.append(part["path"])
        updated_rpt_parts.append({"path": part["path"], "payload": b64(new_txt), "payloadType": "InlineBase64"})
    else:
        updated_rpt_parts.append({"path": part["path"], "payload": part["payload"], "payloadType": "InlineBase64"})

update_def(RPT_ID, updated_rpt_parts)
print("Patched report files:", changed_files)

# --- 2. Smoke test DAX (executeQueries) na CommerceSemanticModel ---
dax_query = """
EVALUATE
ROW(
    "TotalSales", [Total Sales],
    "TotalOrders", [Total Orders],
    "TotalQty", [Total Quantity],
    "Customers", [Customers],
    "ProductsSold", [Products Sold],
    "TotalProducts", [Total Products],
    "TotalCategories", [Total Categories],
    "SalesByShipDate", [Sales by Ship Date],
    "SalesByDueDate", [Sales by Due Date],
    "SalesYTD", CALCULATE([Total Sales], 'Time Intelligence'[Time Calculation] = "YTD")
)
"""
r_q = requests.post(
    f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/executeQueries",
    headers=headers,
    json={"queries": [{"query": dax_query}], "serializerSettings": {"includeNulls": True}},
)
print("executeQueries:", r_q.status_code)
print(json.dumps(r_q.json(), indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, re, time
import requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
NB_TRANSFORM_ID = "32c794a2-da0b-489c-b972-55383831f0c8"
NB_DESIGNER_ID = "f72cb0cd-6632-4a8f-a1e7-62a4b06cb435"
SM_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

def get_def(item_id):
    r = requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{item_id}/getDefinition",
        headers=headers,
    )
    if r.status_code == 202:
        loc = r.headers["Location"]
        while True:
            time.sleep(2)
            p = requests.get(loc, headers=headers)
            p.raise_for_status()
            if p.json().get("status") in ("Succeeded", "Failed"):
                if p.json().get("status") == "Failed":
                    raise RuntimeError(p.text)
                r = requests.get(f"{loc}/result", headers=headers)
                break
    r.raise_for_status()
    return r.json().get("definition", {}).get("parts", [])

# 1. Uruchom TransformAdventureWorks z drop_legacy_dax=True
print("=== 1. RUN TransformAdventureWorks (drop_legacy_dax=True) ===")
r_run = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{NB_TRANSFORM_ID}/jobs/instances?jobType=RunNotebook",
    headers=headers,
    json={
        "executionData": {
            "parameters": {
                "run_mode": {"value": "incremental", "type": "string"},
                "drop_legacy_dax": {"value": True, "type": "bool"},
            }
        }
    },
)
print("Start HTTP:", r_run.status_code)
r_run.raise_for_status()
job_loc = r_run.headers["Location"]
while True:
    time.sleep(5)
    j = requests.get(job_loc, headers=headers).json()
    st = j.get("status")
    print("  Notebook status:", st)
    if st in ("Completed", "Failed", "Cancelled"):
        if st != "Completed":
            raise RuntimeError(f"Notebook failed: {json.dumps(j, indent=2)}")
        break

# 2. Odśwież CommerceSemanticModel bez gold.dax w Lakehouse
print("\n=== 2. REFRESH CommerceSemanticModel ===")
r_ref = requests.post(
    f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes",
    headers=headers,
    json={"notifyOption": "NoNotification"},
)
r_ref.raise_for_status()
while True:
    time.sleep(2)
    hist = requests.get(
        f"https://api.powerbi.com/v1.0/myorg/groups/{WS_ID}/datasets/{SM_ID}/refreshes?$top=1",
        headers=headers,
    ).json()["value"][0]
    if hist["status"] != "Unknown":
        print("Refresh status:", hist["status"])
        if hist["status"] != "Completed":
            raise RuntimeError(f"Refresh failed: {hist}")
        break

# 3. Audyt BPA na żywym TMDL modelu
print("\n=== 3. BPA CHECKS ON CommerceSemanticModel ===")
sm_parts = {p["path"]: base64.b64decode(p["payload"]).decode("utf-8") for p in get_def(SM_ID)}
model_txt = sm_parts["definition/model.tmdl"]
issues = []

if "annotation __PBI_TimeIntelligenceEnabled = 0" not in model_txt:
    issues.append("Auto Date/Time nie jest wyłączone (__PBI_TimeIntelligenceEnabled != 0)")
if "discourageImplicitMeasures" not in model_txt:
    issues.append("Brak discourageImplicitMeasures")
if "directLakeBehavior: directLakeOnly" not in model_txt:
    issues.append("Brak directLakeBehavior: directLakeOnly")
if "ref table dax" in model_txt:
    issues.append("Stara tabela dax wciąż w model.tmdl")

for path, txt in sorted(sm_parts.items()):
    if path.startswith("definition/tables/") and path.endswith(".tmdl"):
        tname = path.split("/")[-1].replace(".tmdl", "")
        if not txt.lstrip().startswith("///"):
            issues.append(f"Brak opisu tabeli: {tname}")
        # Sprawdź miary (formatString + opis ///)
        lines = txt.splitlines()
        for idx, line in enumerate(lines):
            m = re.match(r"^\tmeasure\s+(.+?)\s*=", line)
            if m:
                mname = m.group(1)
                if idx == 0 or not lines[idx - 1].strip().startswith("///"):
                    issues.append(f"Miara bez opisu: {tname}.{mname}")
                block = "\n".join(lines[idx:idx + 12])
                if "formatString:" not in block and "formatStringDefinition" not in block:
                    issues.append(f"Miara bez formatString: {tname}.{mname}")
            c = re.match(r"^\tcolumn\s+(.+)$", line)
            if c:
                cname = c.group(1)
                block = "\n".join(lines[idx:idx + 12])
                is_hidden = "\tisHidden" in block
                if not is_hidden and (idx == 0 or not lines[idx - 1].strip().startswith("///")):
                    issues.append(f"Widoczna kolumna bez opisu: {tname}.{cname}")
                if "dataType: double" in block:
                    issues.append(f"Kolumna używa double zamiast decimal: {tname}.{cname}")

print("BPA issues found:", len(issues))
for i in issues:
    print(" -", i)

# 4. Sprawdź CommerceSalesReport_Designer pod kątem starych odwołań
print("\n=== 4. CHECK CommerceSalesReport_Designer ===")
for part in get_def(NB_DESIGNER_ID):
    if part["path"].endswith(".py") or part["path"].endswith(".ipynb"):
        txt = base64.b64decode(part["payload"]).decode("utf-8")
        hits = [ln.strip() for ln in txt.splitlines() if "dax" in ln.lower() or "product_id" in ln.lower()]
        print(f"{part['path']}: {len(hits)} matching lines")
        for h in hits[:15]:
            print("  ", h[:140])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, time, requests, notebookutils

WS_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
NB_DESIGNER_ID = "f72cb0cd-6632-4a8f-a1e7-62a4b06cb435"

token = notebookutils.credentials.getToken("pbi")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
r = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WS_ID}/items/{NB_DESIGNER_ID}/getDefinition",
    headers=headers,
)
if r.status_code == 202:
    loc = r.headers["Location"]
    while True:
        time.sleep(2)
        p = requests.get(loc, headers=headers)
        if p.json().get("status") in ("Succeeded", "Failed"):
            r = requests.get(f"{loc}/result", headers=headers)
            break

for part in r.json().get("definition", {}).get("parts", []):
    print("=== PART:", part["path"])
    if part["path"] == "notebook-content.py":
        txt = base64.b64decode(part["payload"]).decode("utf-8")
        for i, line in enumerate(txt.splitlines(), 1):
            if any(k in line.lower() for k in ("dax", "entity", "queryref", "min(")):
                print(f"L{i}: {line}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import json
import re
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json",
}

resp = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{REPORT_ID}/getDefinition",
    headers=headers,
)
if resp.status_code == 202:
    op_url = resp.headers["Location"]
    while True:
        time.sleep(2)
        poll = requests.get(op_url, headers=headers)
        data = poll.json()
        if data.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if data["status"] != "Succeeded":
                raise RuntimeError(f"getDefinition failed: {data}")
            resp = requests.get(f"{op_url}/result", headers=headers)
            break

resp.raise_for_status()
parts = resp.json()["definition"]["parts"]

print(f"Pobrano {len(parts)} plików definicji CommerceSalesReport:\n")

dax_hits = 0
min_hits = 0

for part in parts:
    path = part["path"]
    raw_bytes = base64.b64decode(part["payload"])
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        continue

    matches_dax = [
        (i + 1, line.strip())
        for i, line in enumerate(text.splitlines())
        if re.search(r'\bdax\b', line, re.IGNORECASE)
    ]
    if matches_dax:
        dax_hits += len(matches_dax)
        print(f"=== [DAX] {path} ===")
        for ln, content in matches_dax:
            print(f"  L{ln}: {content}")

    matches_min = [
        (i + 1, line.strip())
        for i, line in enumerate(text.splitlines())
        if "Aggregation" in line or "dim_product" in line
    ]
    if "b8e1c9a4f2d64730ab11" in path or ("Min" in text and "dim_product" in text):
        min_hits += 1
        print(f"=== [KARTA/AGREGACJA] {path} ===")
        try:
            pretty = json.dumps(json.loads(text), indent=2, ensure_ascii=False)
            for i, line in enumerate(pretty.splitlines(), 1):
                if any(k in line for k in ("Entity", "Property", "Function", "queryRef", "displayName", "Aggregation", "Column", "Measure")):
                    print(f"  L{i}: {line}")
        except Exception:
            print(text[:1000])

print(f"\nPodsumowanie: znaleziono {dax_hits} linii z 'dax', {min_hits} plików z agregacją/kartą b8e1c9a4f2d64730ab11.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

resp = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{REPORT_ID}/getDefinition",
    headers=headers,
)
if resp.status_code == 202:
    op_url = resp.headers["Location"]
    while True:
        time.sleep(2)
        poll = requests.get(op_url, headers=headers)
        data = poll.json()
        if data.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if data["status"] != "Succeeded":
                raise RuntimeError(f"getDefinition failed: {data}")
            resp = requests.get(f"{op_url}/result", headers=headers)
            break

resp.raise_for_status()
parts = {
    p["path"]: base64.b64decode(p["payload"]).decode("utf-8", errors="ignore")
    for p in resp.json()["definition"]["parts"]
}

targets = [
    "definition/pages/d12b7e8ca0c8db7e0b40/visuals/3fa42660eb73e4ebbbaa/visual.json",
    "definition/pages/d12b7e8ca0c8db7e0b40/visuals/6a475554ab1253309743/visual.json",
    "definition/pages/d12b7e8ca0c8db7e0b40/visuals/7b32f1113e81e2dc0100/visual.json",
]

for path in targets:
    print(f"\n=== KONTEKST 'Entity: dax' w {path} ===")
    lines = parts[path].splitlines()
    for idx, line in enumerate(lines):
        if '"Entity": "dax"' in line:
            start = max(0, idx - 15)
            end = min(len(lines), idx + 20)
            for k in range(start, end):
                print(f"L{k+1}: {lines[k]}")

print("\n=== PEŁNY JSON: b8e1c9a4f2d64730ab11/visual.json ===")
print(parts["definition/pages/d12b7e8ca0c8db7e0b40/visuals/b8e1c9a4f2d64730ab11/visual.json"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
REPORT_ID = "8f9d2626-7e13-4f03-bd16-ddc81b3f55e7"

token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json",
}


def wait_lro(resp):
    if resp.status_code == 202:
        op_url = resp.headers["Location"]
        while True:
            time.sleep(2)
            poll = requests.get(op_url, headers=headers)
            poll.raise_for_status()
            data = poll.json()
            status = data.get("status")
            if status in ("Succeeded", "Failed", "Cancelled"):
                if status != "Succeeded":
                    raise RuntimeError(f"Operacja nie powiodła się: {data}")
                res = requests.get(f"{op_url}/result", headers=headers)
                if res.status_code == 200 and res.text:
                    return res
                return poll
    resp.raise_for_status()
    return resp


def replace_entity_dax(obj):
    count = 0
    if isinstance(obj, dict):
        if obj.get("Entity") == "dax":
            obj["Entity"] = "_Measures"
            count += 1
        for v in obj.values():
            count += replace_entity_dax(v)
    elif isinstance(obj, list):
        for item in obj:
            count += replace_entity_dax(item)
    return count


def make_measure_projection(measure_name, display_name):
    return {
        "field": {
            "Measure": {
                "Expression": {
                    "SourceRef": {
                        "Entity": "_Measures"
                    }
                },
                "Property": measure_name,
            }
        },
        "queryRef": f"_Measures.{measure_name}",
        "nativeQueryRef": measure_name,
        "displayName": display_name,
    }


# 1. Pobranie aktualnej definicji raportu
get_resp = wait_lro(
    requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{REPORT_ID}/getDefinition",
        headers=headers,
    )
)
parts = get_resp.json()["definition"]["parts"]

updated_parts = []
modified_files = []

for part in parts:
    path = part["path"]
    if not path.endswith(".json"):
        updated_parts.append(part)
        continue

    raw_text = base64.b64decode(part["payload"]).decode("utf-8")
    data = json.loads(raw_text)
    changed = False

    # Zamiana wszystkich pozostałych "Entity": "dax" -> "_Measures"
    entity_fixes = replace_entity_dax(data)
    if entity_fixes > 0:
        modified_files.append(f"{path}: zamieniono {entity_fixes}x Entity='dax' -> '_Measures'")
        changed = True

    # Przepięcie karty b8e1c9a4f2d64730ab11 z niejawnych agregacji na jawne miary
    if path.endswith("/visuals/b8e1c9a4f2d64730ab11/visual.json"):
        projections = data["visual"]["query"]["queryState"]["Data"]["projections"]
        new_projections = []
        for proj in projections:
            qref = proj.get("queryRef")
            if qref == "Min(dim_product.product_name)":
                new_projections.append(make_measure_projection("Total Products", "Products"))
                changed = True
                modified_files.append(f"{path}: Min(dim_product.product_name) -> _Measures.Total Products")
            elif qref == "Min(dim_product.product_category_name)":
                new_projections.append(make_measure_projection("Total Categories", "Categories"))
                changed = True
                modified_files.append(f"{path}: Min(dim_product.product_category_name) -> _Measures.Total Categories")
            else:
                new_projections.append(proj)
        data["visual"]["query"]["queryState"]["Data"]["projections"] = new_projections

    if changed:
        new_payload = base64.b64encode(
            json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8")
        ).decode("utf-8")
        updated_parts.append({
            "path": path,
            "payload": new_payload,
            "payloadType": "InlineBase64",
        })
    else:
        updated_parts.append(part)

print("Wykryte zmiany:")
for m in modified_files:
    print(f"  - {m}")

# 2. Wysłanie updateDefinition
upd_resp = wait_lro(
    requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{REPORT_ID}/updateDefinition",
        headers=headers,
        json={"definition": {"parts": updated_parts}},
    )
)
print(f"\nupdateDefinition zakończone sukcesem (HTTP {upd_resp.status_code}).")

# 3. Weryfikacja po zapisie
verify_resp = wait_lro(
    requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{REPORT_ID}/getDefinition",
        headers=headers,
    )
)
verify_parts = verify_resp.json()["definition"]["parts"]

remaining_dax_entity = []
remaining_min_dim = []

for part in verify_parts:
    path = part["path"]
    if not path.endswith(".json"):
        continue
    text = base64.b64decode(part["payload"]).decode("utf-8")
    if '"Entity": "dax"' in text or '"Entity":"dax"' in text:
        remaining_dax_entity.append(path)
    if "Min(dim_product." in text:
        remaining_min_dim.append(path)

print(f"Weryfikacja końcowa: Entity='dax' pozostało w {len(remaining_dax_entity)} plikach, Min(dim_product.*) w {len(remaining_min_dim)} plikach.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import re
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
DESIGNER_NB_ID = "f72cb0cd-6632-4a8f-a1e7-62a4b06cb435"

token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

resp = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{DESIGNER_NB_ID}/getDefinition",
    headers=headers,
)
if resp.status_code == 202:
    op_url = resp.headers["Location"]
    while True:
        time.sleep(2)
        poll = requests.get(op_url, headers=headers)
        poll.raise_for_status()
        data = poll.json()
        if data.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if data["status"] != "Succeeded":
                raise RuntimeError(f"getDefinition failed: {data}")
            resp = requests.get(f"{op_url}/result", headers=headers)
            break

resp.raise_for_status()
parts = resp.json()["definition"]["parts"]
print("Pliki definicji:", [p["path"] for p in parts])

py_part = next(p for p in parts if p["path"].endswith(".py"))
lines = base64.b64decode(py_part["payload"]).decode("utf-8").splitlines()
print(f"\nLiczba linii w {py_part['path']}: {len(lines)}")

print("\n=== Zakres L3055-L3240 ===")
for i in range(3054, min(3240, len(lines))):
    print(f"L{i+1}: {lines[i]}")

print("\n=== Pozostałe wystąpienia 'dax' lub 'Min(dim_product' poza L3055-L3240 ===")
for i, line in enumerate(lines):
    ln = i + 1
    if 3055 <= ln <= 3240:
        continue
    if re.search(r'\bdax\b|Min\(dim_product', line, re.IGNORECASE):
        print(f"L{ln}: {line}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import re
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
DESIGNER_NB_ID = "f72cb0cd-6632-4a8f-a1e7-62a4b06cb435"

token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json",
}


def wait_lro(resp):
    if resp.status_code == 202:
        op_url = resp.headers["Location"]
        while True:
            time.sleep(2)
            poll = requests.get(op_url, headers=headers)
            poll.raise_for_status()
            data = poll.json()
            status = data.get("status")
            if status in ("Succeeded", "Failed", "Cancelled"):
                if status != "Succeeded":
                    raise RuntimeError(f"Operacja nie powiodła się: {data}")
                res = requests.get(f"{op_url}/result", headers=headers)
                if res.status_code == 200 and res.text:
                    return res
                return poll
    resp.raise_for_status()
    return resp


# 1. Pobranie definicji CommerceSalesReport_Designer
get_resp = wait_lro(
    requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{DESIGNER_NB_ID}/getDefinition",
        headers=headers,
    )
)
parts = get_resp.json()["definition"]["parts"]

old_kpi_block = """KPI_NAMES = {
    "dax.Total Sales": "Revenue",
    "dax.Total Quantity": "Units Sold",
    "dax.Total Orders": "Orders",
    "dax.Customers": "Customers",
    "Min(dim_product.product_name)": "Products",
    "Min(dim_product.product_category_name)": "Categories",
}"""

new_kpi_block = """KPI_NAMES = {
    "_Measures.Total Sales": "Revenue",
    "_Measures.Total Quantity": "Units Sold",
    "_Measures.Total Orders": "Orders",
    "_Measures.Customers": "Customers",
    "_Measures.Total Products": "Products",
    "_Measures.Total Categories": "Categories",
}"""

updated_parts = []
replaced = False

for part in parts:
    if part["path"] == "notebook-content.py":
        content = base64.b64decode(part["payload"]).decode("utf-8")
        if old_kpi_block not in content:
            raise RuntimeError("Nie znaleziono oczekiwanego bloku KPI_NAMES w notebook-content.py.")
        new_content = content.replace(old_kpi_block, new_kpi_block, 1)
        replaced = True
        updated_parts.append({
            "path": part["path"],
            "payload": base64.b64encode(new_content.encode("utf-8")).decode("utf-8"),
            "payloadType": "InlineBase64",
        })
    else:
        updated_parts.append(part)

if not replaced:
    raise RuntimeError("Brak pliku notebook-content.py w definicji.")

# 2. Aktualizacja przez updateDefinition
upd_resp = wait_lro(
    requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{DESIGNER_NB_ID}/updateDefinition",
        headers=headers,
        json={"definition": {"parts": updated_parts}},
    )
)
print(f"updateDefinition zakończone sukcesem (HTTP {upd_resp.status_code}).")

# 3. Weryfikacja po zapisie
verify_resp = wait_lro(
    requests.post(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{DESIGNER_NB_ID}/getDefinition",
        headers=headers,
    )
)
verify_py = next(
    base64.b64decode(p["payload"]).decode("utf-8")
    for p in verify_resp.json()["definition"]["parts"]
    if p["path"] == "notebook-content.py"
)

dax_left = re.findall(r'\bdax\b', verify_py, re.IGNORECASE)
min_left = re.findall(r'Min\(dim_product', verify_py)
print(f"Weryfikacja końcowa: 'dax' = {len(dax_left)}, 'Min(dim_product' = {len(min_left)}")

lines = verify_py.splitlines()
print("\n=== Zaktualizowany fragment L3062-L3072 ===")
for i in range(3061, 3072):
    print(f"L{i+1}: {lines[i]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
DATASET_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
PIPELINE_ID = "3f3ba3d6-888b-47de-8fb4-4bd50136fa02"

token = notebookutils.credentials.getToken("pbi")
pbi_headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json",
}
fabric_token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
fabric_headers = {
    "Authorization": f"Bearer {fabric_token}",
    "Content-Type": "application/json",
}

# --- KROK 1: Weryfikacja logiki RLS przez DAX executeQueries ---
print("=== KROK 1: Weryfikacja reguł RLS ===")
rls_query = """
EVALUATE
UNION(
    ROW(
        "Scope", "Full Model (No RLS)",
        "Sales", [Total Sales],
        "Products", [Total Products],
        "Categories", [Total Categories]
    ),
    CALCULATETABLE(
        ROW(
            "Scope", "RLS: Category - Accessories",
            "Sales", [Total Sales],
            "Products", [Total Products],
            "Categories", [Total Categories]
        ),
        'dim_product'[product_category_name] == "Accessories"
    ),
    CALCULATETABLE(
        ROW(
            "Scope", "RLS: Category - Components",
            "Sales", [Total Sales],
            "Products", [Total Products],
            "Categories", [Total Categories]
        ),
        'dim_product'[product_category_name] == "Components"
    )
)
"""

eq_url = f"https://api.powerbi.com/v1.0/myorg/groups/{WORKSPACE_ID}/datasets/{DATASET_ID}/executeQueries"
resp = requests.post(
    eq_url,
    headers=pbi_headers,
    json={"queries": [{"query": rls_query}], "serializerSettings": {"incNulls": True}},
)
resp.raise_for_status()
rows = resp.json()["results"][0]["tables"][0]["rows"]
for r in rows:
    print(f"[{r.get('[Scope]')}] -> Sales: {r.get('[Sales]'):,.2f}, Products: {r.get('[Products]')}, Categories: {r.get('[Categories]')}")

# --- KROK 2: Uruchomienie RunCommerceELT (E2E) ---
print("\n=== KROK 2: Uruchomienie Pipeline RunCommerceELT ===")
run_url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ID}/jobs/instances?jobType=Pipeline"
run_resp = requests.post(run_url, headers=fabric_headers)
run_resp.raise_for_status()

loc = run_resp.headers.get("Location")
instance_id = loc.split("/")[-1] if loc else run_resp.json().get("id")
print(f"Pipeline uruchomiony. Job Instance ID: {instance_id}")

print("Oczekiwanie na zakończenie przebiegu E2E (CopyJob -> Notebook -> Refresh)...")
start_time = time.time()
while True:
    time.sleep(10)
    elapsed = int(time.time() - start_time)
    st_resp = requests.get(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ID}/jobs/instances/{instance_id}",
        headers=fabric_headers,
    )
    st_resp.raise_for_status()
    st_data = st_resp.json()
    status = st_data.get("status")
    print(f"[{elapsed}s] Status: {status}")
    if status in ("Completed", "Failed", "Cancelled"):
        if status != "Completed":
            raise RuntimeError(f"Pipeline zakończył się statusem {status}: {st_data}")
        print(f"\nPipeline RunCommerceELT zakończony sukcesem (status: {status}) w {elapsed}s!")
        break

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
DATASET_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"
PIPELINE_ID = "3f3ba3d6-888b-47de-8fb4-4bd50136fa02"

token = notebookutils.credentials.getToken("pbi")
pbi_headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json",
}
fabric_token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
fabric_headers = {
    "Authorization": f"Bearer {fabric_token}",
    "Content-Type": "application/json",
}

# --- KROK 1: Weryfikacja reguł RLS przez DAX executeQueries ---
print("=== KROK 1: Weryfikacja reguł RLS ===")
rls_query = """
EVALUATE
UNION(
    ROW(
        "Scope", "Full Model (No RLS)",
        "Sales", [Total Sales],
        "Products", [Total Products],
        "Categories", [Total Categories]
    ),
    CALCULATETABLE(
        ROW(
            "Scope", "RLS: Category - Accessories",
            "Sales", [Total Sales],
            "Products", [Total Products],
            "Categories", [Total Categories]
        ),
        'dim_product'[product_category_name] == "Accessories"
    ),
    CALCULATETABLE(
        ROW(
            "Scope", "RLS: Category - Components",
            "Sales", [Total Sales],
            "Products", [Total Products],
            "Categories", [Total Categories]
        ),
        'dim_product'[product_category_name] == "Components"
    )
)
"""

eq_url = f"https://api.powerbi.com/v1.0/myorg/groups/{WORKSPACE_ID}/datasets/{DATASET_ID}/executeQueries"
resp = requests.post(
    eq_url,
    headers=pbi_headers,
    json={"queries": [{"query": rls_query}], "serializerSettings": {"incNulls": True}},
)
resp.raise_for_status()
rows = resp.json()["results"][0]["tables"][0]["rows"]

for r in rows:
    scope = r.get("[Scope]")
    sales = r.get("[Sales]")
    products = r.get("[Products]")
    categories = r.get("[Categories]")
    sales_str = f"{sales:,.2f}" if isinstance(sales, (int, float)) else "0.00 (BLANK)"
    print(f"[{scope}] -> Sales: {sales_str}, Products: {products}, Categories: {categories}")

# --- KROK 2: Uruchomienie Pipeline RunCommerceELT ---
print("\n=== KROK 2: Uruchomienie Pipeline RunCommerceELT ===")
run_url = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ID}/jobs/instances?jobType=Pipeline"
run_resp = requests.post(run_url, headers=fabric_headers)
run_resp.raise_for_status()

loc = run_resp.headers.get("Location")
instance_id = loc.split("/")[-1] if loc else run_resp.json().get("id")
print(f"Pipeline uruchomiony. Job Instance ID: {instance_id}")

print("Oczekiwanie na zakończenie przebiegu E2E (CopyJob -> Notebook -> Refresh)...")
start_time = time.time()
while True:
    time.sleep(10)
    elapsed = int(time.time() - start_time)
    st_resp = requests.get(
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ID}/jobs/instances/{instance_id}",
        headers=fabric_headers,
    )
    st_resp.raise_for_status()
    st_data = st_resp.json()
    status = st_data.get("status")
    print(f"[{elapsed}s] Status: {status}")
    if status in ("Completed", "Failed", "Cancelled"):
        if status != "Completed":
            raise RuntimeError(f"Pipeline zakończył się statusem {status}: {st_data}")
        print(f"\nPipeline RunCommerceELT zakończony sukcesem (status: {status}) w {elapsed}s!")
        break

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
DATASET_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"

token = notebookutils.credentials.getToken("pbi")
pbi_headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
fabric_token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
fabric_headers = {"Authorization": f"Bearer {fabric_token}", "Content-Type": "application/json"}

# 1. Unikalne wartości kategorii w dim_product
cat_query = """
EVALUATE
TOPN(
    20,
    SUMMARIZE(
        'dim_product',
        'dim_product'[product_category_name],
        "Products", [Total Products],
        "Sales", [Total Sales]
    ),
    [Sales], DESC
)
"""
eq_url = f"https://api.powerbi.com/v1.0/myorg/groups/{WORKSPACE_ID}/datasets/{DATASET_ID}/executeQueries"
resp = requests.post(eq_url, headers=pbi_headers, json={"queries": [{"query": cat_query}]})
resp.raise_for_status()

print("=== TOP 20 KATEGORII W MODELU (wg Sales) ===")
for r in resp.json()["results"][0]["tables"][0]["rows"]:
    cat = r.get("dim_product[product_category_name]")
    prods = r.get("[Products]")
    sales = r.get("[Sales]")
    sales_str = f"{sales:,.2f}" if isinstance(sales, (int, float)) else "0.00"
    print(f"  - '{cat}': Products={prods}, Sales={sales_str}")

# 2. Inspekcja ról TMDL w modelu
def_resp = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{DATASET_ID}/getDefinition",
    headers=fabric_headers,
)
if def_resp.status_code == 200:
    for p in def_resp.json().get("definition", {}).get("parts", []):
        if "role" in p["path"].lower():
            txt = base64.b64decode(p["payload"]).decode("utf-8")
            print(f"\n=== {p['path']} ===")
            print(txt.strip())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
DATASET_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"

fabric_token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {"Authorization": f"Bearer {fabric_token}", "Content-Type": "application/json"}

resp = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/items/{DATASET_ID}/getDefinition",
    headers=headers,
)
if resp.status_code == 202:
    op_url = resp.headers["Location"]
    while True:
        time.sleep(2)
        poll = requests.get(op_url, headers=headers)
        poll.raise_for_status()
        data = poll.json()
        if data.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if data["status"] != "Succeeded":
                raise RuntimeError(f"getDefinition failed: {data}")
            resp = requests.get(f"{op_url}/result", headers=headers)
            break

resp.raise_for_status()
parts = resp.json()["definition"]["parts"]

print(f"Pobrano {len(parts)} plików TMDL:")
for p in parts:
    path = p["path"]
    if "role" in path.lower() or path.endswith("model.tmdl"):
        txt = base64.b64decode(p["payload"]).decode("utf-8")
        print(f"\n=== {path} ===")
        print(txt.strip())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"
DATASET_ID = "1c381dc2-eff1-4f16-9bb6-9c5caad62c2e"

token = notebookutils.credentials.getToken("pbi")
pbi_headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

rls_query = """
EVALUATE
UNION(
    ROW(
        "Scope", "Full Model (No RLS)",
        "Sales", [Total Sales],
        "Products", [Total Products],
        "Categories", [Total Categories]
    ),
    CALCULATETABLE(
        ROW(
            "Scope", "RLS: Category - Accessories",
            "Sales", [Total Sales],
            "Products", [Total Products],
            "Categories", [Total Categories]
        ),
        'dim_product'[product_category_name] IN {"Bike Racks", "Bike Stands", "Bottles and Cages", "Cleaners", "Fenders"}
    ),
    CALCULATETABLE(
        ROW(
            "Scope", "RLS: Category - Components",
            "Sales", [Total Sales],
            "Products", [Total Products],
            "Categories", [Total Categories]
        ),
        'dim_product'[product_category_name] IN {"Bottom Brackets", "Brakes", "Chains", "Cranksets", "Derailleurs", "Forks", "Handlebars"}
    )
)
"""

eq_url = f"https://api.powerbi.com/v1.0/myorg/groups/{WORKSPACE_ID}/datasets/{DATASET_ID}/executeQueries"
resp = requests.post(
    eq_url,
    headers=pbi_headers,
    json={"queries": [{"query": rls_query}], "serializerSettings": {"incNulls": True}},
)
resp.raise_for_status()

print("=== WYNIKI TESTU REGUŁ RLS ===")
for r in resp.json()["results"][0]["tables"][0]["rows"]:
    scope = r.get("[Scope]")
    sales = r.get("[Sales]")
    products = r.get("[Products]")
    categories = r.get("[Categories]")
    sales_str = f"{sales:,.2f}" if isinstance(sales, (int, float)) else "0.00"
    print(f"[{scope}] -> Sales: {sales_str}, Products: {products}, Categories: {categories}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"

fabric_token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {
    "Authorization": f"Bearer {fabric_token}",
    "Content-Type": "application/json",
}

print("=== Pobieranie stanu Git dla Workspace ===")
resp = requests.get(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/git/status",
    headers=headers,
)

if resp.status_code == 202:
    op_url = resp.headers["Location"]
    while True:
        time.sleep(2)
        poll = requests.get(op_url, headers=headers)
        poll.raise_for_status()
        data = poll.json()
        status = data.get("status")
        if status in ("Succeeded", "Failed", "Cancelled"):
            if status != "Succeeded":
                raise RuntimeError(f"git/status failed: {data}")
            resp = requests.get(f"{op_url}/result", headers=headers)
            break

resp.raise_for_status()
git_status = resp.json()

print(f"workspaceHead: {git_status.get('workspaceHead')}")
print(f"remoteCommitHash: {git_status.get('remoteCommitHash')}")

changes = git_status.get("changes", [])
print(f"\nLiczba oczekujących zmian: {len(changes)}")
for ch in changes:
    meta = ch.get("itemMetadata", {})
    item_type = meta.get("itemType")
    display_name = meta.get("displayName")
    change = ch.get("workspaceChange")
    conflict = ch.get("conflictType")
    print(f"  - [{change}] {item_type}: '{display_name}' (conflict: {conflict})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import time
import requests

WORKSPACE_ID = "8f884394-33ba-4d62-bed2-a3f3e69c2dc0"

fabric_token = notebookutils.credentials.getToken("https://api.fabric.microsoft.com")
headers = {
    "Authorization": f"Bearer {fabric_token}",
    "Content-Type": "application/json",
}

resp = requests.get(
    f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/git/status",
    headers=headers,
)
if resp.status_code == 202:
    op_url = resp.headers["Location"]
    while True:
        time.sleep(2)
        poll = requests.get(op_url, headers=headers)
        poll.raise_for_status()
        data = poll.json()
        if data.get("status") in ("Succeeded", "Failed", "Cancelled"):
            if data["status"] != "Succeeded":
                raise RuntimeError(f"git/status failed: {data}")
            resp = requests.get(f"{op_url}/result", headers=headers)
            break

resp.raise_for_status()
changes = resp.json().get("changes", [])

print(f"Znaleziono {len(changes)} zmian. Szczegóły obiektów:")
for ch in changes:
    meta = ch.get("itemMetadata", {})
    name = meta.get("displayName")
    print(f"\n--- {name} ---")
    print(json.dumps(ch, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
