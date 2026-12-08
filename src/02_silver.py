"""Silver layer: clean the raw incident extract and write it as an Iceberg table in Polaris.

Run from the project root (PySpark 4.1.1 from .venv, compatible with Iceberg 1.11):
    env -u SPARK_HOME -u PYTHONPATH .venv/bin/python src/02_silver.py
Requires the POLARIS_CREDENTIAL environment variable (client_id:client_secret of the `dev` principal).
"""
import os

from pyspark.sql import SparkSession, functions as F

BUCKET = os.environ.get("BUCKET", os.environ.get("KUBERNETES_NAMESPACE", "user-l-minet-ece"))
RAW_PATH = f"s3a://{BUCKET}/bigdata_project/raw/historique_incidents_rerA_rerB_m6_2025-12_2026-11.csv"
POLARIS_URI = os.environ.get("POLARIS_URI", "http://polaris:8181")
POLARIS_CATALOG = os.environ.get("POLARIS_CATALOG", BUCKET)
SILVER_TABLE = "polaris.silver.commute_events"

PACKAGES = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0",
    "org.apache.hadoop:hadoop-aws:3.4.2",
])

# Status codes of the source, translated into English
STATUS = {"pb": "disrupted", "bq": "interrupted", "tx": "planned_works", "ok": "resolved"}


def build_spark():
    """Spark session with S3 access and the Polaris REST catalog (same setup as lab 9)."""
    return (
        SparkSession.builder.appName("commute-silver").master("local[1]")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.driver.memory", "512m")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["AWS_S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.polaris.type", "rest")
        .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
        .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
        .config("spark.sql.catalog.polaris.credential", os.environ["POLARIS_CREDENTIAL"])
        .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
        .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        .getOrCreate()
    )


def read_raw(spark, path):
    """Read the raw CSV as strings only: types are set explicitly in to_silver."""
    return (
        spark.read.option("header", True).option("sep", ";")
        .option("multiLine", True).option("escape", '"')
        .csv(path)
    )


def to_silver(raw):
    """Rename columns in English, cast types, flag quality issues, normalise the text."""
    status_map = F.create_map(*[F.lit(v) for pair in STATUS.items() for v in pair])
    text = F.lower(F.concat_ws(" ", F.col("titre evenement"), F.col("message evenement")))
    text = F.translate(text, "àâäéèêëîïôöùûüç", "aaaeeeeiioouuuc")
    text = F.trim(F.regexp_replace(text, r"[^a-z0-9]+", " "))

    silver = (
        raw.select(
            F.to_date("date journee").alias("service_date"),
            F.col("mode").alias("network"),
            F.col("ligne").alias("line"),
            F.col("id incident").alias("incident_id"),
            F.col("index evenement").cast("int").alias("event_index"),
            F.col("id evenement").alias("event_id"),
            F.to_timestamp_ntz(F.col("date de début evenement")).alias("event_start"),
            F.to_timestamp_ntz(F.col("date de fin evenement")).alias("event_end"),
            F.col("duree evenement total (minutes)").cast("double").alias("source_duration_min"),
            F.col("statut evenement").alias("status_code"),
            F.coalesce(F.col("origine incident"), F.lit("Unknown")).alias("cause"),
            F.col("titre evenement").alias("title"),
            F.col("message evenement").alias("message"),
            text.alias("text_norm"),
        )
        .withColumn("status", status_map[F.col("status_code")])
        .withColumn("is_planned_works", F.col("status_code") == "tx")
        .withColumn("duration_min",
                    F.expr("timestampdiff(SECOND, event_start, event_end)") / 60)
        .withColumn("is_valid_period", F.col("event_end") > F.col("event_start"))
        .dropDuplicates(["service_date", "incident_id", "event_index"])
    )
    return silver


def quality_report(raw, silver):
    """Print the data quality figures used in the report."""
    print("Raw rows:", raw.count())
    print("Silver rows (after removing exact duplicate events):", silver.count())
    print("Missing cause (set to 'Unknown'):", raw.filter(F.col("origine incident").isNull()).count())
    print("End before start (invalid period):", silver.filter(F.col("duration_min") < 0).count())
    print("Zero-length events:", silver.filter(F.col("duration_min") == 0).count())
    print("Planned works (status tx):", silver.filter("is_planned_works").count())
    silver.groupBy("line", "status").count().orderBy("line", "status").show(truncate=False)


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    raw = read_raw(spark, RAW_PATH)
    silver = to_silver(raw).cache()
    quality_report(raw, silver)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.silver")
    silver.writeTo(SILVER_TABLE).createOrReplace()
    print("Written:", SILVER_TABLE, "-", spark.table(SILVER_TABLE).count(), "rows")
    spark.stop()


if __name__ == "__main__":
    main()
