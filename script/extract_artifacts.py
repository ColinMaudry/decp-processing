import os
import sqlite3

import polars as pl
from dotenv import load_dotenv

load_dotenv()

db = os.getenv("PREFECT_DB_PATH", "./prefect.db")
connection = sqlite3.connect(db)

df = pl.read_database("SELECT key, created, data FROM artifact", connection)
df = df.filter(pl.col("key").is_not_null())
# Déséchapper la chaîne JSON avant de la décoder
df = df.with_columns(
    pl.col("data")
    .str.replace_all(r'\\"', '"')  # Remplace \" par "
    .str.replace_all(r"\\n", "\n")  # Optionnel : remplace \n si présent
    .str.replace_all(r"\\r", "\r")  # Optionnel : remplace \r si présent
    .str.json_decode(dtype=pl.List)
)
print(df)
