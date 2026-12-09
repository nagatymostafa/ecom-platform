import os
import sys
import zipfile
import subprocess

LOCAL_DIR = os.environ.get("LOCAL_DATA_DIR", "/opt/ecom-platform/local_data")
ZIP_PATH = os.path.join(LOCAL_DIR, "olist.zip")
EXTRACT_DIR = os.path.join(LOCAL_DIR, "olist_csv")
HDFS_RAW_BASE = os.environ.get("HDFS_RAW_BASE", "/data/ecom/raw/files")

ENTITY_FILES = {
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

def main():
    os.makedirs(EXTRACT_DIR, exist_ok=True)
    if not os.path.exists(ZIP_PATH):
        print(f"Downloading Olist via Kaggle CLI into {LOCAL_DIR}...")
        cmd = ["kaggle", "datasets", "download", "-d", "olistbr/brazilian-ecommerce", "-p", LOCAL_DIR]
        res = subprocess.run(cmd)
        if res.returncode != 0:
            print(f"ERROR: Place olist.zip manually at {ZIP_PATH} or configure ~/.kaggle/kaggle.json")
            sys.exit(1)
        downloaded = os.path.join(LOCAL_DIR, "brazilian-ecommerce.zip")
        if os.path.exists(downloaded):
            os.rename(downloaded, ZIP_PATH)

    with zipfile.ZipFile(ZIP_PATH, "r") as zf:
        zf.extractall(EXTRACT_DIR)
    print("Extracted CSV files successfully.")

    for entity, filename in ENTITY_FILES.items():
        local_file = os.path.join(EXTRACT_DIR, filename)
        if not os.path.exists(local_file):
            raise FileNotFoundError(f"Missing expected CSV: {local_file}")
        hdfs_dir = f"{HDFS_RAW_BASE}/{entity}"
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", local_file, f"{hdfs_dir}/{filename}"], check=True)
        print(f"Uploaded {filename} -> {hdfs_dir}/")

if __name__ == "__main__":
    main()
