"""
Email Risk Assessment Report — DSA & DCA
========================================

A weekly automated report for the Internal Audit Team that audits the email
addresses of active Digital Savings Account (DSA, product_code=2522) and
Digital Current Account (DCA, product_code=1150) customers.

For each product the script computes:
    - Total active customers (as of yesterday IST)
    - Customers with missing email
    - Customers with invalid (badly-formatted) email
    - Customers whose email belongs to a curated high-risk domain list
      (privacy / disposable / temporary mailbox providers)

The summary counts are posted to a Slack channel along with two CSV files
containing the row-level high-risk customer details (one per product),
attached as threaded replies under the summary message.

Scheduling
----------
Triggered weekly via ASTRA every Monday at 2:00 PM IST. The script itself is
schedule-agnostic — it always reports for "yesterday IST".

Snapshot date selection
-----------------------
The source table `s3_tool_propagator.adh625_masked` is partitioned by
`report_date` (daily). The script targets `report_date = yesterday IST`. If
that partition is not yet available, it falls back (unlimited look-back) to
the most recent available `report_date <= yesterday` and notes the fallback
in the Slack summary.
"""

import os
import glob
import shutil
import traceback
import uuid
from datetime import datetime, timedelta

import boto3
import pytz
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession, functions as F
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

# ============================================================
# CONFIG
# ============================================================
# Slack credentials are fetched from AWS Secrets Manager at runtime — see
# get_secrets() below. The secret JSON must contain a "slack_token" field.
SLACK_SECRET_NAME = "prod/data/analytics/common-token"
SLACK_SECRET_REGION = "ap-south-1"
SLACK_CHANNEL = "C0AG94SB9DW"
LOCAL_TMP_DIR = "/tmp/email_risk_assessment"

# Products in scope. Each entry drives the SQL filters for that product.
#   product_code   -> filter on s3_tool_propagator.adh625_masked.product_code
#   account_suffix -> 4-char window at positions 5..8 of account_number in
#                     druid_gold.user_savings_details (used to pick the right
#                     savings/current account row per customer)
PRODUCTS = [
    {"label": "DSA", "product_code": 2522, "account_suffix": "2522"},
    {"label": "DCA", "product_code": 1150, "account_suffix": "1150"},
]

# Curated list of high-risk email domains (verbatim from the DSA notebook).
# Privacy / disposable / temporary mailbox providers + suspicious xyz domains
# previously flagged by the Risk team.
HIGH_RISK_DOMAINS = [
    "protonmail.com",
    "proton.me",
    "flash.co",
    "protonmail.ch",
    "tutanota.com",
    "tutamail.com",
    "tutanota.de",
    "sharklasers.com",
    "yopmail.com",
    "duck.com",
    "temp.incred.com",
    "470815.xyz",
    "756833.xyz",
    "ayaen.xyz",
    "lakshit.xyz",
    "lookman.xyz",
]

os.makedirs(LOCAL_TMP_DIR, exist_ok=True)


# ============================================================
# HELPERS
# ============================================================
def log(msg: str) -> None:
    print(f"[INFO] {msg}", flush=True)


def get_secrets(secret_name: str, region_name: str = SLACK_SECRET_REGION) -> dict:
    """Fetch a JSON secret from AWS Secrets Manager and return it as a dict."""
    session = boto3.session.Session()
    client = session.client(service_name="secretsmanager", region_name=region_name)
    try:
        response = client.get_secret_value(SecretId=secret_name)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code == "ResourceNotFoundException":
            raise Exception(f"The requested secret {secret_name} was not found")
        if code == "InvalidRequestException":
            raise Exception(f"The request was invalid due to: {e}")
        raise Exception(f"The request failed because of: {e}")

    secret = response.get("SecretString")
    if isinstance(secret, str):
        # Secret is stored as a JSON-like string, e.g. {"slack_token": "xoxb-..."}
        secret = eval(secret)  # noqa: S307 - matches existing repo pattern
    return secret


def write_df_to_single_csv(df, spark_tmp_dir: str, final_csv_path: str) -> None:
    """Write a Spark DataFrame to a single CSV file with a header row.

    Spark writes a directory of part files; we coalesce to one partition and
    then copy the single part file out to a deterministic path. If the input
    DataFrame is empty (no part file produced), a header-only CSV is written
    using the DataFrame's schema so that the audit team always receives a
    well-formed file.
    """
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(spark_tmp_dir)
    )

    os.makedirs(os.path.dirname(final_csv_path), exist_ok=True)

    part_files = sorted(glob.glob(os.path.join(spark_tmp_dir, "part-*.csv")))
    if part_files:
        shutil.copy(part_files[0], final_csv_path)
    else:
        with open(final_csv_path, "w") as f:
            f.write(",".join(df.columns) + "\n")


def cleanup_path(path: str) -> None:
    if not path:
        return
    if os.path.isdir(path):
        shutil.rmtree(path, ignore_errors=True)
    elif os.path.isfile(path):
        try:
            os.remove(path)
        except Exception:
            pass


# ============================================================
# SQL BUILDERS
# ============================================================
def build_product_df2(spark, product_label: str, product_code: int,
                      account_suffix: str, snapshot_date_str: str):
    """Join the 3 source tables and return one row per active customer for
    the given product, with their decrypted latest email address.

    Source tables:
      - s3_tool_propagator.adh625_masked   (active accounts as of report_date)
      - druid_gold.user_savings_details    (customer_id -> uuid mapping)
      - uid_db_gold_pii.customers          (encrypted email; decrypted via UDF)

    Output columns: customer_id, product_code, uuid, account_status, email_address
    """
    query = f"""
    WITH base AS (
        SELECT DISTINCT
            CAST(customer_id AS STRING) AS customer_id,
            CAST(product_code AS INT) AS product_code
        FROM s3_tool_propagator.adh625_masked
        WHERE accountstatus = 'ACTIVE'
          AND report_date = DATE '{snapshot_date_str}'
          AND customer_type = 'Individual'
          AND product_group IN ('Saving Account', 'Current Account')
          AND product_code = {product_code}
    ),
    user_savings_ranked AS (
        SELECT
            CAST(customer_id AS STRING) AS customer_id,
            user_id AS uuid,
            account_status,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(customer_id AS STRING)
                ORDER BY created_at DESC, updated_at DESC
            ) AS rn
        FROM druid_gold.user_savings_details
        WHERE __is_deleted = false
          AND user_id IS NOT NULL
          AND customer_id IS NOT NULL
          AND SUBSTRING(TRIM(account_number), 5, 4) = '{account_suffix}'
    ),
    customer_uuid AS (
        SELECT
            b.customer_id,
            b.product_code,
            u.uuid,
            u.account_status
        FROM base b
        LEFT JOIN user_savings_ranked u
          ON b.customer_id = u.customer_id
         AND u.rn = 1
    ),
    pii_ranked AS (
        SELECT
            id AS uuid,
            decryptFunction(email) AS email_address,
            ROW_NUMBER() OVER (
                PARTITION BY id
                ORDER BY created_at DESC, updated_at DESC
            ) AS rn
        FROM uid_db_gold_pii.customers
    ),
    pii_latest AS (
        SELECT uuid, email_address
        FROM pii_ranked
        WHERE rn = 1
          AND email_address IS NOT NULL
          AND TRIM(email_address) <> ''
          AND UPPER(TRIM(email_address)) NOT IN ('N/A', 'NA')
    )
    SELECT
        cu.customer_id,
        cu.product_code,
        cu.uuid,
        cu.account_status,
        p.email_address
    FROM customer_uuid cu
    LEFT JOIN pii_latest p
      ON cu.uuid = p.uuid
    """
    log(f"Building base dataframe for {product_label} (product_code={product_code})")
    return spark.sql(query)


def compute_email_metrics(spark, view_name: str) -> dict:
    """Return total / missing-email / invalid-email customer counts for the
    given df2 temp view.

    Definitions (disjoint buckets):
      - missing : email_address IS NULL after the join chain
      - invalid : non-null email that is blank / 'N/A' / 'NA' / has spaces /
                  no '@' / multiple '@' / fails the standard email regex
      - valid   : everything else (not reported here)
    """
    row = spark.sql(f"""
        SELECT
            COUNT(DISTINCT customer_id) AS total_customers,
            SUM(CASE WHEN email_address IS NULL THEN 1 ELSE 0 END) AS missing_email,
            SUM(CASE
                WHEN email_address IS NOT NULL AND (
                       TRIM(email_address) = ''
                    OR UPPER(TRIM(email_address)) IN ('N/A', 'NA')
                    OR email_address NOT LIKE '%@%'
                    OR email_address LIKE '%@%@%'
                    OR email_address LIKE '% %'
                    OR TRIM(email_address) NOT RLIKE
                       '^[a-zA-Z0-9._%+\\-]+@[a-zA-Z0-9.\\-]+\\.[a-zA-Z]{{2,}}$'
                ) THEN 1 ELSE 0 END
            ) AS invalid_email
        FROM {view_name}
    """).collect()[0]

    return {
        "total": int(row["total_customers"] or 0),
        "missing": int(row["missing_email"] or 0),
        "invalid": int(row["invalid_email"] or 0),
    }


def build_high_risk_flagged_df(spark, view_name: str):
    """Return one row per (high-risk) customer whose latest email's domain
    matches the curated HIGH_RISK_DOMAINS list.

    Matching logic mirrors the original DSA notebook:
      - EXACT     : email domain == listed domain
      - SUBDOMAIN : email domain ends with '.<listed_domain>'
      - CONTAINS  : email domain contains listed_domain as substring
    Each customer is kept only once (best-priority match) via ROW_NUMBER.
    """
    domains_sql = ",\n            ".join(f"'{d}'" for d in HIGH_RISK_DOMAINS)

    query = f"""
    WITH domain_list AS (
        SELECT explode(array(
            {domains_sql}
        )) AS listed_domain
    ),
    base AS (
        SELECT
            d.customer_id,
            d.product_code,
            d.uuid,
            d.account_status,
            d.email_address,
            lower(trim(regexp_extract(d.email_address, '@([^@]+)$', 1))) AS domain
        FROM {view_name} d
        WHERE d.email_address IS NOT NULL
          AND trim(d.email_address) <> ''
    ),
    matched AS (
        SELECT
            b.*,
            l.listed_domain AS matched_list_domain,
            CASE
                WHEN b.domain = l.listed_domain THEN 'EXACT'
                WHEN b.domain LIKE concat('%.', l.listed_domain) THEN 'SUBDOMAIN'
                WHEN b.domain LIKE concat('%', l.listed_domain, '%') THEN 'CONTAINS'
            END AS domain_match_flag,
            ROW_NUMBER() OVER (
                PARTITION BY b.customer_id, b.product_code, b.uuid,
                             b.account_status, b.email_address
                ORDER BY
                    CASE
                        WHEN b.domain = l.listed_domain THEN 1
                        WHEN b.domain LIKE concat('%.', l.listed_domain) THEN 2
                        ELSE 3
                    END,
                    length(l.listed_domain) DESC
            ) AS rn
        FROM base b
        JOIN domain_list l
          ON b.domain = l.listed_domain
          OR b.domain LIKE concat('%.', l.listed_domain)
          OR b.domain LIKE concat('%', l.listed_domain, '%')
    )
    SELECT
        customer_id,
        product_code,
        uuid,
        account_status,
        email_address,
        domain,
        matched_list_domain,
        domain_match_flag
    FROM matched
    WHERE rn = 1
    ORDER BY customer_id
    """
    return spark.sql(query)


def domain_breakdown(df_flagged) -> list:
    """Return [(domain, distinct_customer_count), ...] sorted by count desc."""
    rows = (
        df_flagged
        .groupBy("domain")
        .agg(F.countDistinct("customer_id").alias("cnt"))
        .orderBy(F.desc("cnt"), F.asc("domain"))
        .collect()
    )
    return [(r["domain"], int(r["cnt"])) for r in rows]


def format_breakdown(label: str, breakdown: list) -> str:
    if not breakdown:
        return f"*High-risk domain breakdown — {label}:* (no high-risk emails found)"
    lines = [f"*High-risk domain breakdown — {label}:*"]
    for domain, cnt in breakdown:
        lines.append(f"  • {domain}: {cnt:,}")
    return "\n".join(lines)


# ============================================================
# INIT
# ============================================================
spark = (
    SparkSession.builder
    .appName("email_risk_assessment")
    .enableHiveSupport()
    .getOrCreate()
)

# Spark 3 needs these for legacy parquet datetime/timestamp partitions.
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "LEGACY")
spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", "LEGACY")

# PII decrypt UDF — `decryptFunction(...)` is used inside the SQL above to
# decrypt the `email` column from uid_db_gold_pii.customers.
spark.udf.registerJavaFunction("decryptFunction", "com.piixie.SparkDecrypt")

slack_token = get_secrets(SLACK_SECRET_NAME)["slack_token"]
slack_client = WebClient(token=slack_token)

# Track Spark caches and local artifacts so the `finally` block can clean up.
cached_dfs = []
artifacts = []

try:
    # ============================================================
    # 1) DETERMINE REPORT DATE (yesterday IST, with unlimited fallback)
    # ============================================================
    ist = pytz.timezone("Asia/Kolkata")
    now_ist = datetime.now(ist)
    intended_date = (now_ist - timedelta(days=1)).date()
    intended_date_str = intended_date.strftime("%Y-%m-%d")
    log(f"Intended report_date (yesterday IST): {intended_date_str}")

    # Find the latest available report_date <= intended_date in adh625_masked.
    latest_row = spark.sql(f"""
        SELECT MAX(report_date) AS d
        FROM s3_tool_propagator.adh625_masked
        WHERE report_date <= DATE '{intended_date_str}'
    """).collect()[0]

    actual_date = latest_row["d"]
    if actual_date is None:
        raise RuntimeError(
            f"No snapshot found in s3_tool_propagator.adh625_masked "
            f"on or before {intended_date_str}"
        )

    actual_date_str = actual_date.strftime("%Y-%m-%d")
    fallback_used = (actual_date_str != intended_date_str)
    log(
        f"Using snapshot report_date = {actual_date_str} "
        f"(fallback={'YES' if fallback_used else 'NO'})"
    )

    # ============================================================
    # 2) BUILD METRICS + HIGH-RISK DF FOR EACH PRODUCT
    # ============================================================
    per_product = {}

    for cfg in PRODUCTS:
        label = cfg["label"]
        view_name = f"df2_{label.lower()}"

        df2 = build_product_df2(
            spark,
            product_label=label,
            product_code=cfg["product_code"],
            account_suffix=cfg["account_suffix"],
            snapshot_date_str=actual_date_str,
        ).cache()
        cached_dfs.append(df2)
        df2.createOrReplaceTempView(view_name)

        metrics = compute_email_metrics(spark, view_name)

        df_flagged = build_high_risk_flagged_df(spark, view_name).cache()
        cached_dfs.append(df_flagged)

        breakdown = domain_breakdown(df_flagged)
        high_risk_count = sum(cnt for _, cnt in breakdown)

        per_product[label] = {
            "total": metrics["total"],
            "missing": metrics["missing"],
            "invalid": metrics["invalid"],
            "high_risk": high_risk_count,
            "breakdown": breakdown,
            "flagged_df": df_flagged,
        }

        log(
            f"{label}: total={metrics['total']:,}, "
            f"missing={metrics['missing']:,}, invalid={metrics['invalid']:,}, "
            f"high_risk={high_risk_count:,}"
        )

    # ============================================================
    # 3) WRITE HIGH-RISK CSVs LOCALLY
    # ============================================================
    run_ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]
    csv_paths = {}

    for label in ("DSA", "DCA"):
        spark_tmp_dir = os.path.join(LOCAL_TMP_DIR, f"{label}_flagged_{run_ts}")
        final_csv = os.path.join(
            LOCAL_TMP_DIR,
            f"{label}_High_Risk_Email_Data_{intended_date_str}.csv",
        )
        artifacts.extend([spark_tmp_dir, final_csv])

        write_df_to_single_csv(
            per_product[label]["flagged_df"], spark_tmp_dir, final_csv
        )
        csv_paths[label] = final_csv
        log(f"Wrote {final_csv}")

    # ============================================================
    # 4) BUILD AND POST SLACK SUMMARY
    # ============================================================
    fallback_note = ""
    if fallback_used:
        fallback_note = (
            f"\n:warning: Yesterday's snapshot unavailable; "
            f"using report_date = {actual_date_str}"
        )

    dsa = per_product["DSA"]
    dca = per_product["DCA"]

    summary_text = (
        f"*Email Risk Assessment Report — {intended_date_str}*"
        f"{fallback_note}\n\n"
        f"Total active DSA customers till {intended_date_str}: "
        f"{dsa['total']:,} (customers with missing emails: {dsa['missing']:,})\n"
        f"Total active DCA customers till {intended_date_str}: "
        f"{dca['total']:,} (customers with missing emails: {dca['missing']:,})\n\n"
        f"Total DSA customers with invalid email: {dsa['invalid']:,}\n"
        f"Total DCA customers with invalid email: {dca['invalid']:,}\n\n"
        f"Total DSA customers with high-risk emails: {dsa['high_risk']:,}\n"
        f"Total DCA customers with high-risk emails: {dca['high_risk']:,}\n\n"
        f"{format_breakdown('DSA', dsa['breakdown'])}\n\n"
        f"{format_breakdown('DCA', dca['breakdown'])}"
    )

    summary_resp = slack_client.chat_postMessage(
        channel=SLACK_CHANNEL, text=summary_text
    )
    summary_thread_ts = summary_resp["ts"]
    log("Posted summary message to Slack.")

    # Attach both high-risk CSVs as threaded replies under the summary.
    for label in ("DSA", "DCA"):
        path = csv_paths[label]
        slack_client.files_upload_v2(
            channel=SLACK_CHANNEL,
            thread_ts=summary_thread_ts,
            file=path,
            filename=os.path.basename(path),
            title=os.path.basename(path).rsplit(".", 1)[0],
            initial_comment=(
                f"{label} high-risk email data | "
                f"customers={per_product[label]['high_risk']:,} | "
                f"snapshot report_date={actual_date_str}"
            ),
        )
        log(f"Uploaded {os.path.basename(path)} to Slack thread.")

except SlackApiError as e:
    err = e.response.get("error")
    log(f"Slack API error: {err}")
    try:
        slack_client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=f":x: Email Risk Assessment failed due to Slack API error: {err}",
        )
    except Exception:
        pass
    raise

except Exception as e:
    log(f"Job failed: {type(e).__name__}: {e}")
    try:
        slack_client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=(
                f":x: Email Risk Assessment failed: "
                f"{type(e).__name__}: {str(e)[:700]}"
            ),
        )
    except Exception:
        pass
    print(traceback.format_exc(), flush=True)
    raise

finally:
    # Release Spark caches
    for df in cached_dfs:
        try:
            df.unpersist()
        except Exception:
            pass

    # Remove local CSVs / Spark output dirs
    for p in artifacts:
        cleanup_path(p)

    try:
        spark.stop()
    except Exception:
        pass

    log("Spark stopped. Job done.")
