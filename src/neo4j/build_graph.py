
import os
import hashlib
from pathlib import Path

import pandas as pd
from neo4j import GraphDatabase


def build_communication_graph(
    csv_path: Path,
    uri: str = "bolt://localhost:7687",
    user: str = "neo4j",
    password: str = "secretpassword",
    batch_size: int = 1000,
) -> None:

    if not csv_path.exists():
        raise FileNotFoundError(f"File not found: {csv_path}")

    # Connect to Neo4j
    driver = GraphDatabase.driver(
        uri,
        auth=(user, password)
    )

    query = """
    UNWIND $rows AS row

    MERGE (src:Host {ip: row.src})
    MERGE (dst:Host {ip: row.dst})

    MERGE (f:Flow {flow_id: row.flow_id})
    ON CREATE SET
        f.source_file = row.source_file,
        f.dst_port = row.port,
        f.label = row.label

    MERGE (src)-[:ORIGINATED]->(f)
    MERGE (f)-[:DESTINED_TO]->(dst)
    """

    total_processed = 0

    try:
        driver.verify_connectivity()

        with driver.session() as session:

            # Create uniqueness constraints
            session.run("""
                CREATE CONSTRAINT host_ip_unique IF NOT EXISTS
                FOR (h:Host)
                REQUIRE h.ip IS UNIQUE
            """)

            session.run("""
                CREATE CONSTRAINT flow_id_unique IF NOT EXISTS
                FOR (f:Flow)
                REQUIRE f.flow_id IS UNIQUE
            """)

            # Read CSV in chunks
            for chunk in pd.read_csv(
                csv_path,
                chunksize=batch_size,
                low_memory=False
            ):

                src_col = next(
                    (c for c in ["id.orig_h", "id_orig_h", "orig_h"]
                     if c in chunk.columns),
                    None
                )

                dst_col = next(
                    (c for c in ["id.resp_h", "id_resp_h", "resp_h"]
                     if c in chunk.columns),
                    None
                )

                port_col = next(
                    (c for c in ["id.resp_p", "id_resp_p", "resp_p"]
                     if c in chunk.columns),
                    None
                )

                label_col = next(
                    (c for c in ["label", "detailed-label",
                                 "detailed_label"]
                     if c in chunk.columns),
                    None
                )

                if not src_col or not dst_col:
                    raise ValueError(
                        f"Source/destination IP columns not found. "
                        f"Available columns: {list(chunk.columns)}"
                    )

                rows = []

                for index, record in chunk.iterrows():

                    src = record[src_col]
                    dst = record[dst_col]

                    if pd.isna(src) or pd.isna(dst):
                        continue

                    port = -1
                    if port_col and pd.notna(record[port_col]):
                        try:
                            port = int(float(record[port_col]))
                        except (ValueError, TypeError):
                            pass

                    label = "unknown"
                    if label_col and pd.notna(record[label_col]):
                        label = str(record[label_col])

                    # Stable ID for each row in this source file
                    unique_value = (
                        f"{csv_path.resolve()}|{index}"
                    )

                    flow_id = hashlib.sha256(
                        unique_value.encode("utf-8")
                    ).hexdigest()

                    rows.append({
                        "flow_id": flow_id,
                        "src": str(src),
                        "dst": str(dst),
                        "port": port,
                        "label": label,
                        "source_file": csv_path.name
                    })

                if rows:
                    session.run(query, rows=rows)
                    total_processed += len(rows)

        print(
            f"Successfully processed {total_processed} flows "
            f"from {csv_path.name}"
        )

    finally:
        driver.close()


if __name__ == "__main__":

    cleaned_file = Path(
        "data/cleaned/sample_iot23_clean.csv"
    )

    build_communication_graph(
        csv_path=cleaned_file,
        uri=os.getenv(
            "NEO4J_URI",
            "bolt://localhost:7687"
        ),
        user=os.getenv("NEO4J_USER", "neo4j"),
        password=os.getenv(
            "NEO4J_PASSWORD",
            "secretpassword"
        )
    )
