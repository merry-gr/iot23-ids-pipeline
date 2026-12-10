import os
from pymongo import MongoClient


def explore_mongo(
    mongo_uri: str = "mongodb://admin:secretpassword@localhost:27017/",
    db_name: str = "iot23_db",
    collection_name: str = "network_flows",
) -> None:
    client = MongoClient(mongo_uri)
    col = client[db_name][collection_name]

    total = col.count_documents({})
    print(f"إجمالي التدفقات في {db_name}.{collection_name}: {total}")

    if total > 0:
        sample = col.find_one({}, {"_id": 0})
        print("أعمدة/مفاتيح أول وثيقة:", list(sample.keys())[:10])

        top_labels = list(
            col.aggregate([
                {"$group": {"_id": "$label", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
                {"$limit": 5},
            ])
        )
        print("أكثر الفئات تكراراً:", top_labels)

    client.close()


if __name__ == "__main__":
    uri = os.getenv("MONGO_URI", "mongodb://admin:secretpassword@localhost:27017/")
    explore_mongo(mongo_uri=uri)
