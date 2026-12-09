import argparse
import json
import os
import subprocess
import tempfile
import time
import requests

def fetch_rates_with_retry(biz_date, retries=3, timeout=10):
    url = f"https://api.frankfurter.dev/v1/{biz_date}?base=BRL&symbols=USD,EUR"
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, timeout=timeout)
            resp.raise_for_status()
            payload = resp.json()
            rates = payload.get("rates", {})
            if "USD" not in rates:
                raise ValueError(f"Missing USD rate in payload: {payload}")
            return {
                "ingest_date": biz_date,
                "rate_date": payload.get("date", biz_date),
                "base_currency": payload.get("base", "BRL"),
                "brl_to_usd": float(rates["USD"]),
                "brl_to_eur": float(rates.get("EUR", 0.0)),
            }
        except Exception as exc:
            last_err = exc
            print(f"[Attempt {attempt}/{retries}] API error: {exc}")
            time.sleep(2 * attempt)
    raise RuntimeError(f"Failed to fetch Frankfurter API after {retries} attempts: {last_err}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="Business date YYYY-MM-DD")
    parser.add_argument("--hdfs-base", default="/data/ecom")
    args = parser.parse_args()

    record = fetch_rates_with_retry(args.date)
    hdfs_dir = f"{args.hdfs_base}/raw/api/frankfurter/ingest_date={args.date}"

    with tempfile.NamedTemporaryFile(mode="w", suffix=".jsonl", delete=False) as tf:
        tf.write(json.dumps(record) + "\n")
        tmp_path = tf.name

    try:
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", tmp_path, f"{hdfs_dir}/rates.jsonl"], check=True)
        print(f"Saved API JSONL to {hdfs_dir}/rates.jsonl -> {record}")
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)

if __name__ == "__main__":
    main()
