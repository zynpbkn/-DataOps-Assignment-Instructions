import io
import os

import boto3
import pandas as pd
from sqlalchemy import create_engine, text

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
S3_KEY = os.getenv("S3_ACCESS_KEY", "dataops")
S3_SECRET = os.getenv("S3_SECRET_KEY", "Ankara06")
BUCKET = "dataops-bronze"
KEY = "raw/dirty_store_transactions.csv"

PG_URL = os.getenv("PG_URL", "postgresql+psycopg2://airflow:airflow@postgres:5432/traindb")
TABLE = "clean_data_transactions"


def read_raw() -> pd.DataFrame:
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_KEY,
        aws_secret_access_key=S3_SECRET,
        region_name="us-east-1",
    )
    body = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    return pd.read_csv(io.BytesIO(body), dtype=str)


def clean(df: pd.DataFrame) -> pd.DataFrame:
    print(f"raw rows: {len(df)}")

    # 1. Kolon adları: küçük harf, boşluk yerine _
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

    # 2. Metin kolonları: baştaki/sondaki boşluk, boş string -> NaN
    text_cols = ["store_id", "store_location", "product_category", "product_id"]
    for c in text_cols:
        df[c] = df[c].str.strip().replace("", pd.NA)

    # 3. Şehir adı: harf/rakam/boşluk dışındaki karakterleri sil (New York( -> New York)
    df["store_location"] = (
        df["store_location"]
        .str.replace(r"[^A-Za-z0-9 ]", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
        .replace("", pd.NA)
    )

    # 4. Para kolonları: $ ve , temizle, sayıya çevir
    for c in ["mrp", "cp", "discount", "sp"]:
        df[c] = pd.to_numeric(
            df[c].str.replace(r"[$,\s]", "", regex=True), errors="coerce"
        )

    # 5. Tarih kolonu
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date

    # 6. Eksik değerler
    #    - anahtar kolonlar (store_id, product_id) veya tarih yoksa satır kullanılamaz -> sil
    df = df.dropna(subset=["store_id", "product_id", "date"])
    #    - kategori/şehir eksikse 'unknown'
    df["store_location"] = df["store_location"].fillna("unknown")
    df["product_category"] = df["product_category"].fillna("unknown")
    #    - sp eksikse mrp - discount ile hesapla
    df["sp"] = df["sp"].fillna(df["mrp"] - df["discount"])
    #    - kalan sayısal eksikleri olan satırları sil
    df = df.dropna(subset=["mrp", "cp", "discount", "sp"])

    # 7. Mantıksız değerler: negatif fiyat/indirim
    df = df[(df[["mrp", "cp", "discount", "sp"]] >= 0).all(axis=1)]

    # 8. Yinelenen kayıtlar
    df = df.drop_duplicates()

    print(f"clean rows: {len(df)}")
    return df


def write(df: pd.DataFrame) -> None:
    engine = create_engine(PG_URL)
    # Full load: tabloyu boşalt, sonra ekle. Tekrar çalışınca satırlar çoğalmaz.
    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE public.{TABLE}"))
        df.to_sql(TABLE, conn, schema="public", if_exists="append", index=False)
    print(f"loaded {len(df)} rows into public.{TABLE}")


if __name__ == "__main__":
    write(clean(read_raw()))