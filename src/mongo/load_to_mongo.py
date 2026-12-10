import os
import hashlib
from pathlib import Path

import pandas as pd
from pymongo import MongoClient, ASCENDING, UpdateOne


def load_csv_to_mongo(
    csv_path: Path,
    mongo_uri: str = "mongodb://admin:secretpassword@localhost:27018/?authSource=admin",
    db_name: str = "iot23_db",
    collection_name: str = "network_flows",
    batch_size: int = 5000,
) -> None:

    if not csv_path.exists():
        raise FileNotFoundError(f"الملف غير موجود: {csv_path}")

    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)

    try:
        client.admin.command("ping")

        col = client[db_name][collection_name]

        # Indexes
        col.create_index([("source_file", ASCENDING)])
        col.create_index([("label", ASCENDING)])
        col.create_index([("record_id", ASCENDING)], unique=True)

        total_processed = 0

        for chunk in pd.read_csv(
            csv_path,
            chunksize=batch_size,
            low_memory=False
        ):
            chunk = chunk.astype(object).where(pd.notna(chunk), None)

            operations = []

            for record in chunk.to_dict(orient="records"):
                # Stable ID to avoid duplicate imports
                raw_id = (
                    str(csv_path.resolve())
                    + "|"
                    + str(total_processed)
                )

                record_id = hashlib.sha256(
                    raw_id.encode("utf-8")
                ).hexdigest()

                record["record_id"] = record_id

                operations.append(
                    UpdateOne(
                        {"record_id": record_id},
                        {"$setOnInsert": record},
                        upsert=True
                    )
                )

                total_processed += 1

            if operations:
                col.bulk_write(operations, ordered=False)

        print(
            f"تمت معالجة {total_processed} وثيقة في "
            f"{db_name}.{collection_name}"
        )

    finally:
        client.close()


if __name__ == "__main__":
    cleaned_file = Path("data/cleaned/sample_iot23_clean.csv")

    uri = os.getenv(
        "MONGO_URI",
        "mongodb://admin:secretpassword@localhost:27018/?authSource=admin"
    )

    load_csv_to_mongo(cleaned_file, mongo_uri=uri)
