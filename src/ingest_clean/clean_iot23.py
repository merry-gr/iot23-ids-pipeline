import json
from pathlib import Path
import pandas as pd


def clean_iot23_file(input_csv: Path, output_csv: Path, report_path: Path, chunksize: int = 100_000) -> None:
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    report_path.parent.mkdir(parents=True, exist_ok=True)

    if output_csv.exists():
        output_csv.unlink()

    raw_rows = 0
    clean_rows = 0
    dropped_duplicates = 0
    null_counts: dict[str, int] = {}
    label_counts: dict[str, int] = {}
    first_chunk = True

    # بعض ملفات Zeek/IoT-23 تستعمل الفاصلة أو tab؛ نجرّب الفاصلة افتراضياً
    reader = pd.read_csv(
        input_csv,
        chunksize=chunksize,
        low_memory=False,
        na_values=["-", "(empty)", "", "NA", "NaN", "null"],
    )

    for chunk in reader:
        raw_rows += len(chunk)

        # توحيد أسماء الأعمدة (إزالة المسافات وتوحيد الأحرف الصغيرة)
        chunk.columns = [str(col).strip().lower().replace(" ", "_") for col in chunk.columns]

        # تسجيل عدد القيم الفارغة لكل عمود
        for col, cnt in chunk.isna().sum().items():
            null_counts[col] = null_counts.get(col, 0) + int(cnt)

        # إضافة معلومة المصدر (provenance)
        chunk["source_file"] = input_csv.name

        # تتبع توزيع الفئات إن وجد عمود label أو detailed-label
        for label_col in ["label", "detailed-label", "detailed_label"]:
            if label_col in chunk.columns:
                vc = chunk[label_col].fillna("unknown").astype(str).value_counts()
                for k, v in vc.items():
                    label_counts[k] = label_counts.get(k, 0) + int(v)
                break

        # إزالة الأسطر المكررة داخل الدفعة
        before_dedup = len(chunk)
        chunk = chunk.drop_duplicates()
        dropped_duplicates += before_dedup - len(chunk)

        clean_rows += len(chunk)
        chunk.to_csv(output_csv, mode="a", index=False, header=first_chunk)
        first_chunk = False

    report = {
        "source_file": input_csv.name,
        "raw_rows": raw_rows,
        "clean_rows": clean_rows,
        "dropped_duplicates_in_chunks": dropped_duplicates,
        "retention_ratio": round(clean_rows / raw_rows, 4) if raw_rows > 0 else 0.0,
        "top_null_columns": dict(sorted(null_counts.items(), key=lambda x: x[1], reverse=True)[:10]),
        "label_distribution": label_counts,
    }

    report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"تم التنظيف: {clean_rows}/{raw_rows} سطر محفوظ في {output_csv}")
    print(f"تقرير الجودة محفوظ في {report_path}")


if __name__ == "__main__":
    sample_input = Path("data/raw/sample_iot23.csv")
    sample_output = Path("data/cleaned/sample_iot23_clean.csv")
    sample_report = Path("reports/quality_sample_iot23.json")

    if sample_input.exists():
        clean_iot23_file(sample_input, sample_output, sample_report)
    else:
        print(f"الملف {sample_input} مازال ما راهش كاين؛ حط ملف CSV فيه أو غيّر المسار.")