"""Download the Kaggle basketball dataset and load every SQLite table into bronze Delta tables."""
import argparse
import glob
import os
import shutil
import sqlite3
import tempfile

from databricks.sdk.runtime import dbutils, spark
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

DATASET = "wyattowalsh/basketball"
CHUNK_ROWS = 200_000


def download_dataset(volume_dir: str, secret_scope: str) -> str:
    """Download and unzip the dataset into the volume; return the path of the .sqlite file."""
    # Credentials must be in the environment before the kaggle package is imported.
    token = dbutils.secrets.get(secret_scope, "kaggle_api_token").strip()
    if not token:
        raise ValueError(f"Secret {secret_scope}/kaggle_api_token is empty")
    print(f"Kaggle token length: {len(token)}")
    os.environ["KAGGLE_API_TOKEN"] = token
    # Also write the file the client reads by default.
    kaggle_dir = os.path.expanduser("~/.kaggle")
    os.makedirs(kaggle_dir, exist_ok=True)
    token_file = os.path.join(kaggle_dir, "access_token")
    with open(token_file, "w") as f:
        f.write(token)
    os.chmod(token_file, 0o600)
    from kaggle.api.kaggle_api_extended import KaggleApi

    api = KaggleApi()
    api.authenticate()
    os.makedirs(volume_dir, exist_ok=True)
    api.dataset_download_files(DATASET, path=volume_dir, unzip=True, quiet=False)
    candidates = glob.glob(os.path.join(volume_dir, "**", "*.sqlite"), recursive=True)
    candidates += glob.glob(os.path.join(volume_dir, "**", "*.db"), recursive=True)
    if not candidates:
        raise FileNotFoundError(f"No SQLite file found in {volume_dir}")
    return max(candidates, key=os.path.getmtime)


def load_table(conn: sqlite3.Connection, table: str, target: str) -> int:
    """Copy one SQLite table into a Delta table, all columns as strings (raw layer)."""
    cur = conn.execute(f'SELECT * FROM "{table}"')
    columns = [d[0] for d in cur.description]
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    total = 0
    first = True
    while True:
        rows = cur.fetchmany(CHUNK_ROWS)
        if not rows:
            break
        data = [tuple(None if v is None else str(v) for v in r) for r in rows]
        df = spark.createDataFrame(data, schema).withColumn("_ingested_at", F.current_timestamp())
        df.write.mode("overwrite" if first else "append").option("overwriteSchema", "true").saveAsTable(target)
        first = False
        total += len(rows)
    if first:  # empty table: still create it
        spark.createDataFrame([], schema).withColumn("_ingested_at", F.current_timestamp()).write.mode(
            "overwrite"
        ).saveAsTable(target)
    return total


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--secret-scope", default="kaggle")
    p.add_argument("--exclude", default="", help="comma-separated SQLite tables to skip")
    args = p.parse_args()

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{args.catalog}`.`{args.schema}`")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{args.catalog}`.`{args.schema}`.`raw`")
    volume_dir = f"/Volumes/{args.catalog}/{args.schema}/raw/basketball"

    sqlite_path = download_dataset(volume_dir, args.secret_scope)
    print(f"SQLite file: {sqlite_path}")

    # SQLite needs random access; work on a local copy instead of the volume FUSE mount.
    local = os.path.join(tempfile.mkdtemp(), "basketball.sqlite")
    shutil.copy(sqlite_path, local)
    conn = sqlite3.connect(local)
    excluded = {t.strip() for t in args.exclude.split(",") if t.strip()}
    tables = [
        r[0]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
    ]
    for t in tables:
        if t in excluded:
            print(f"skip {t}")
            continue
        target = f"`{args.catalog}`.`{args.schema}`.`bronze_{t}`"
        n = load_table(conn, t, target)
        print(f"{t}: {n} rows -> {target}")
    conn.close()


if __name__ == "__main__":
    main()
