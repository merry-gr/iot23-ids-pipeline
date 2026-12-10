import json
from pathlib import Path
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report


def train_intrusion_model(csv_path: Path, report_out: Path) -> None:
    if not csv_path.exists():
        raise FileNotFoundError(f"الملف غير موجود: {csv_path}")

    df = pd.read_csv(csv_path, low_memory=False)
    label_col = next((c for c in ["label", "detailed-label", "detailed_label"] if c in df.columns), None)

    if not label_col:
        raise ValueError("عمود التصنيف (label) غير موجود في البيانات.")

    # اختيار الأعمدة الرقمية الأساسية للتدريب
    numeric_cols = df.select_dtypes(include=["number"]).columns.tolist()
    X = df[numeric_cols].fillna(0)
    y = df[label_col].fillna("unknown").astype(str)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y if y.nunique() > 1 else None
    )

    clf = RandomForestClassifier(n_estimators=100, random_state=42, n_jobs=-1)
    clf.fit(X_train, y_train)

    y_pred = clf.predict(X_test)
    report_dict = classification_report(y_test, y_pred, output_dict=True, zero_division=0)

    report_out.parent.mkdir(parents=True, exist_ok=True)
    report_out.write_text(json.dumps(report_dict, indent=2, ensure_ascii=False), encoding="utf-8")

    print("تم تدريب النموذج بنجاح! ملخص النتائج:")
    print(classification_report(y_test, y_pred, zero_division=0))


if __name__ == "__main__":
    cleaned_file = Path("data/cleaned/sample_iot23_clean.csv")
    metrics_report = Path("reports/ml_metrics.json")
    train_intrusion_model(cleaned_file, metrics_report)
    