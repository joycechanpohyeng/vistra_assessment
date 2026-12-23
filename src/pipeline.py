import argparse, json, logging, os
from pathlib import Path
from pyspark.sql import functions as F
from src.config import ParamsConfig
from utils.spark_session import SparkSessionManager
from src.transformations import data_standardize, deduplicate, validate
import sqlite3


LOG = logging.getLogger("vistra_etl")

TARGET_COLUMNS = [  "source_entity_id",
                    "entity_name", 
                    "entity_type", 
                    "registration_number", 
                    "incorporation_date", 
                    "country_new",
                    "country_code", 
                    "state_code", 
                    "status", 
                    "industry", 
                    "contact_email", 
                    "last_update",
                    "created_at"]

TARGET_COLUMNS_REJ = TARGET_COLUMNS + ["source_entity_id", "reject_reason"]


def write_sqlite(df, settings):

    if not settings.sqlite_path:
        LOG.warning("SQLite database path not configured; skipping SQLite load.")
        return 0

    # Convert Spark DataFrame to Pandas DataFrame
    pandas_df = df.toPandas()

    # Connect to SQLite database
    conn = sqlite3.connect(settings.sqlite_path)

    try:
        # Write data into SQLite table
        pandas_df.to_sql(
            name=settings.sqlite_table,
            con=conn,
            if_exists="append",
            index=False
        )

        LOG.info("Successfully loaded %s records into SQLite.", len(pandas_df))

        return len(pandas_df)

    finally:
        conn.close()

def run(cfg):
    settings =ParamsConfig()
    
    output_path = Path(settings.output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    
    
    try:
        spark_manager = SparkSessionManager(shuffle_partitions=settings.shuffle_partitions)
        spark = spark_manager.conn()
        
        # extract
        raw = spark_manager.read_source(settings.input_path).cache() 
        
        input_count = raw.count()
        LOG.info("Read %s source records", input_count)
        
        # transform
        # standardize, handle deduplicate accepted records and rejected records, validate records
        standardized = data_standardize(raw).cache()
        deduped, duplicate_conflicts, duplicate_count = deduplicate(standardized)
        accepted, rejected = validate(deduped)
        reject_df = rejected.unionByName(duplicate_conflicts, allowMissingColumns=True) # concat df_msg_tagging -> reject_reason
        
        accepted = accepted.withColumn("created_at", F.current_timestamp())
        reject_df = reject_df.withColumn("created_at", F.current_timestamp())
        
        target = accepted.select(*TARGET_COLUMNS)
        reject_df = reject_df.select(*TARGET_COLUMNS_REJ)
        
        # load
        target.toPandas().to_csv(output_path / "clean_entities.csv", index=False)
        reject_df.toPandas().to_csv(output_path / "rejected_entities.csv", index=False)
        
        loaded = write_sqlite(target, settings)
        
        # trace run records
        report = {
          "input_records": input_count,
          "deduplicated_records": deduped.count(),
          "duplicate_rows_removed": duplicate_count,
          "duplicate_conflict_records": duplicate_conflicts.count(),
          "accepted_records": accepted.count(),
          "rejected_records": rejected.count(),
          "mysql_loaded_records": loaded,
          "null_counts_before": {c: raw.filter(F.col(c).isNull() | (F.trim(F.col(c)) == "")).count() for c in raw.columns},
          "rejection_reasons": {r["reject_reason"]: r["count"] for r in reject_df.groupBy("reject_reason").count().collect()}
        }
        (output_path / "quality_report.json").write_text(json.dumps(report, indent=2, default=str))
        LOG.info("ETL complete: %s", report)
        spark_manager.stop()
        return report
    except Exception as e:
        LOG.exception("ETL failed: %s", e)
        raise


if __name__ == "__main__":
    # simulate airflow CLI args for local testing
    parser = argparse.ArgumentParser(description="Vistra GEP PySpark ETL")
    parser.add_argument("--input", default=os.getenv("INPUT_PATH", "data/legacy_entities.csv"))  #input file path
    parser.add_argument("--output", default=os.getenv("OUTPUT_DIR", "output"))# output directory path
    # parser.add_argument("--shuffle-partitions", default=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")))
    args = parser.parse_args()
    
    # create logger and trigger run
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    cfg = ParamsConfig(input_path=args.input, output_dir=args.output)
    
    result = run(cfg)
    print(json.dumps(result, indent=2))
