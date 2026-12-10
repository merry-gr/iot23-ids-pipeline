import os
from pathlib import Path
import pandas as pd
from pymongo import MongoClient


def load_csv_to_mongo(
    csv_path: Path,
    mongo_uri: str = "mongodb://admin:secretpassword@localhost:27017/",
    db_name: str = "iot23_db",
    collection_name: str = "network_flows",
    batch_size: int = 5000,
) -> None:
    if not csv_path.exists():
        raise FileNotFoundError(f"الملف غير موجود: {csv_path}")

    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")

    col = client[db_name][collection_name]
    col.create_index("source_file")
    col.create_index("label")

    total_inserted = 0
    for chunk in pd.read_csv(csv_path, chunksize=batch_size, low_memory=False):
        records = chunk.where(pd.notna(chunk), None).to_dict(orient="records")
        if records:
            col.insert_many(records, ordered=False)
            total_inserted += len(records)

    print(f"تم إدخال {total_inserted} وثيقة في {db_name}.{collection_name}")
    client.close()


if __name__ == "__main__":
    cleaned_file = Path("data/cleaned/sample_iot23_clean.csv")
    uri = os.getenv("MONGO_URI", "mongodb://admin:secretpassword@localhost:27017/")
    load_csv_to_mongo(cleaned_file, mongo_uri=uri)