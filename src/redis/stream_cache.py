
import os
from pathlib import Path

import pandas as pd
import redis


def delete_project_keys(r, pattern):
    """Delete only keys belonging to this project's statistics."""
    keys = list(r.scan_iter(match=pattern, count=1000))

    if keys:
        r.delete(*keys)


def cache_flow_stats_to_redis(
    csv_path: Path,
    host: str = "localhost",
    port: int = 6379,
    batch_size: int = 5000,
) -> None:

    if not csv_path.exists():
        raise FileNotFoundError(f"File not found: {csv_path}")

    r = redis.Redis(
        host=host,
        port=port,
        decode_responses=True
    )

    try:
        r.ping()
        print("Redis connection successful.")

        # Reset only this project's statistics
        delete_project_keys(r, "iot23:ip:flows:*")
        delete_project_keys(r, "iot23:label:count:*")

        total_processed = 0

        for df in pd.read_csv(
            csv_path,
            chunksize=batch_size,
            low_memory=False
        ):

            src_col = next(
                (c for c in ["id.orig_h", "id_orig_h", "orig_h"]
                 if c in df.columns),
                None
            )

            label_col = next(
                (c for c in ["label", "detailed-label",
                             "detailed_label"]
                 if c in df.columns),
                None
            )

            if not src_col:
                raise ValueError("Source IP column not found.")

            # Count flows per source IP
            ip_counts = (
                df[src_col]
                .dropna()
                .astype(str)
                .value_counts()
            )

            # Count flows per label
            if label_col:
                labels = (
                    df[label_col]
                    .fillna("unknown")
                    .astype(str)
                )
            else:
                labels = pd.Series(
                    ["unknown"] * len(df),
                    index=df.index
                )

            label_counts = labels.value_counts()

            pipe = r.pipeline()

            for ip, count in ip_counts.items():
                pipe.incrby(
                    f"iot23:ip:flows:{ip}",
                    int(count)
                )

            for label, count in label_counts.items():
                pipe.incrby(
                    f"iot23:label:count:{label}",
                    int(count)
                )

            pipe.execute()
            total_processed += len(df)

        print(f"Processed {total_processed} flows.")

        print("\nLabel statistics:")
        for key in r.scan_iter(
            match="iot23:label:count:*",
            count=1000
        ):
            print(key, "=", r.get(key))

    finally:
        r.close()


if __name__ == "__main__":

    cleaned_file = Path(
        "data/cleaned/sample_iot23_clean.csv"
    )

    cache_flow_stats_to_redis(
        csv_path=cleaned_file,
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", 6379))
    )
