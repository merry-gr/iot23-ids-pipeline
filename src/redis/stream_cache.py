import os
from pathlib import Path
import pandas as pd
import redis


def cache_flow_stats_to_redis(
    csv_path: Path,
    host: str = "localhost",
    port: int = 6379,
    limit_rows: int = 10_000,
) -> None:
    if not csv_path.exists():
        raise FileNotFoundError(f"الملف غير موجود: {csv_path}")

    r = redis.Redis(host=host, port=port, decode_responses=True)
    r.ping()  # التأكد من الاتصال بـ Redis

    df = pd.read_csv(csv_path, nrows=limit_rows, low_memory=False)
    src_col = next((c for c in ["id.orig_h", "id_orig_h", "orig_h"] if c in df.columns), None)
    label_col = next((c for c in ["label", "detailed-label", "detailed_label"] if c in df.columns), None)

    if not src_col:
        raise ValueError("تعذر إيجاد عمود IP المصدر.")

    pipe = r.pipeline()
    for _, row in df.iterrows():
        src_ip = str(row[src_col])
        label = str(row[label_col]) if label_col and pd.notna(row[label_col]) else "unknown"

        # زيادة عداد التدفقات لكل IP مصدر
        pipe.incr(f"ip:flows:{src_ip}")
        # زيادة عداد كل نوع تصنيف (Benign / Malicious)
        pipe.incr(f"label:count:{label}")

    pipe.execute()
    print(f"تم تخزين إحصائيات {len(df)} تدفق في Redis بنجاح.")
    print("توزيع التصنيفات في Redis:", {k: r.get(k) for k in r.keys("label:count:*")})


if __name__ == "__main__":
    cleaned_file = Path("data/cleaned/sample_iot23_clean.csv")
    cache_flow_stats_to_redis(
        csv_path=cleaned_file,
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", 6379)),
    )
    