import os
from pathlib import Path
from neo4j import GraphDatabase
import pandas as pd


def build_communication_graph(
    csv_path: Path,
    uri: str = "bolt://localhost:7687",
    user: str = "neo4j",
    password: str = "secretpassword",
    limit_rows: int = 5000,
) -> None:
    if not csv_path.exists():
        raise FileNotFoundError(f"الملف غير موجود: {csv_path}")

    df = pd.read_csv(csv_path, nrows=limit_rows, low_memory=False)

    # توحيد أسماء الأعمدة الشائعة في Zeek/IoT-23
    src_col = next((c for c in ["id.orig_h", "id_orig_h", "orig_h"] if c in df.columns), None)
    dst_col = next((c for c in ["id.resp_h", "id_resp_h", "resp_h"] if c in df.columns), None)
    port_col = next((c for c in ["id.resp_p", "id_resp_p", "resp_p"] if c in df.columns), None)
    label_col = next((c for c in ["label", "detailed-label", "detailed_label"] if c in df.columns), None)

    if not src_col or not dst_col:
        raise ValueError(f"تعذر إيجاد أعمدة IP المصدر/الوجهة. الأعمدة المتاحة: {list(df.columns)}")

    rows = []
    for _, r in df.iterrows():
        if pd.notna(r[src_col]) and pd.notna(r[dst_col]):
            rows.append({
                "src": str(r[src_col]),
                "dst": str(r[dst_col]),
                "port": int(r[port_col]) if port_col and pd.notna(r[port_col]) else -1,
                "label": str(r[label_col]) if label_col and pd.notna(r[label_col]) else "unknown",
            })

    driver = GraphDatabase.driver(uri, auth=(user, password))
    query = """
    UNWIND $rows AS row
    MERGE (a:Host {ip: row.src})
    MERGE (b:Host {ip: row.dst})
    MERGE (a)-[rel:COMMUNICATES_WITH {dst_port: row.port, label: row.label}]->(b)
    ON CREATE SET rel.flow_count = 1
    ON MATCH SET rel.flow_count = rel.flow_count + 1
    """

    with driver.session() as session:
        session.run(query, rows=rows)

    driver.close()
    print(f"تم بناء الغراف من {len(rows)} تدفق في Neo4j.")


if __name__ == "__main__":
    cleaned_file = Path("data/cleaned/sample_iot23_clean.csv")
    build_communication_graph(
        csv_path=cleaned_file,
        uri=os.getenv("NEO4J_URI", "bolt://localhost:7687"),
        user=os.getenv("NEO4J_USER", "neo4j"),
        password=os.getenv("NEO4J_PASSWORD", "secretpassword"),
    )