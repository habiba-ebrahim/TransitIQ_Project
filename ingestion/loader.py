import csv
import sys
from datetime import datetime
from pathlib import Path

import pyodbc
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from config.config import CONNECTION_STRING
RAW_DIR = Path("data/raw")
FEED_VERSION = "v1"
BATCH_SIZE = 10000

# folder name -> (city_id, country_code, country_name)
CITIES = {
    "dubai":     (1, "AE", "United_Arab_Emirates"),
    "cairo":     (2, "EG", "Egypt"),
    "france":    (3, "FR", "France"),
    "hong_kong": (4, "HK", "Hong_Kong"),
    "brazil":    (5, "BR", "Brazil"),
}

# أي عمود من دول موجود في الملف بيتعمله global_ مقابل بالشكل Country_ID
GLOBAL_ID_COLUMNS = {
    "agency_id", "route_id", "trip_id", "stop_id", "service_id",
    "shape_id", "fare_id", "parent_station",
    "from_stop_id", "to_stop_id", "from_route_id", "to_route_id",
    "from_trip_id", "to_trip_id",
}

META_TYPES = {
    "city_id": "INT",
    "country_code": "NVARCHAR(5)",
    "country_name": "NVARCHAR(100)",
    "feed_version": "NVARCHAR(100)",
    "source_file": "NVARCHAR(255)",
    "ingestion_timestamp": "DATETIME2",
}

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))


def get_existing_columns(cursor, table):
    cursor.execute(
        """
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = 'ods' AND TABLE_NAME = ?
        """,
        table,
    )
    return {row[0] for row in cursor.fetchall()}

RESERVED = set(META_TYPES.keys()) | {"ods_id"}


def to_db_columns(header):
    """لو اسم عمود في الملف بيتعارض مع عمود metadata، ضيف له src_"""
    return [f"src_{h}" if h in RESERVED else h for h in header]


def ensure_table(cursor, table, data_columns):
    existing = get_existing_columns(cursor, table)

    if not existing:
        data_sql = ",\n    ".join(f"[{c}] NVARCHAR(4000) NULL" for c in data_columns)
        meta_sql = ",\n    ".join(f"[{c}] {t} NULL" for c, t in META_TYPES.items())
        cursor.execute(
            f"""
            CREATE TABLE ods.[{table}] (
                ods_id BIGINT IDENTITY(1,1) PRIMARY KEY,
                {data_sql},
                {meta_sql}
            )
            """
        )
        cursor.execute(
            f"""
            CREATE INDEX ix_{table}_city_version
            ON ods.[{table}] (city_id, feed_version)
            """
        )
        print(f"  created table ods.{table}")
        return

    # الجدول موجود: ضيف أي عمود ناقص (اختلاف الأعمدة بين المدن)
    for c in data_columns:
        if c not in existing:
            cursor.execute(f"ALTER TABLE ods.[{table}] ADD [{c}] NVARCHAR(4000) NULL")
            print(f"  added column {c} to ods.{table}")

    for c, t in META_TYPES.items():
        if c not in existing:
            cursor.execute(f"ALTER TABLE ods.[{table}] ADD [{c}] {t} NULL")


def load_file(connection, city_id, country_code, country_name, file_path):
    table = file_path.stem          # stops.txt -> ods.stops
    cursor = connection.cursor()
    cursor.fast_executemany = True
    ts = datetime.now()

    with open(file_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = [h.strip() for h in next(reader)]

        id_positions = [i for i, c in enumerate(header) if c in GLOBAL_ID_COLUMNS]
        global_cols = [f"global_{header[i]}" for i in id_positions]
        data_columns = to_db_columns(header) + global_cols

        ensure_table(cursor, table, data_columns)
        connection.commit()

        # منع التكرار: امسح بيانات نفس المدينة والنسخة قبل التحميل
        cursor.execute(
            f"""
            DELETE FROM ods.[{table}]
            WHERE city_id = ? AND feed_version = ?
            """,
            city_id, FEED_VERSION,
        )
        connection.commit()

        all_cols = data_columns + list(META_TYPES.keys())
        col_sql = ", ".join(f"[{c}]" for c in all_cols)
        placeholders = ", ".join("?" for _ in all_cols)
        sql = f"INSERT INTO ods.[{table}] ({col_sql}) VALUES ({placeholders})"

        meta = [city_id, country_code, country_name, FEED_VERSION, file_path.name, ts]
        n_cols = len(header)
        batch, total = [], 0

        for row in reader:
            if not row:
                continue
            row = row[:n_cols] + [None] * (n_cols - len(row))
            row = [v if v != "" else None for v in row]

            globals_ = [
                f"{country_name}_{row[i]}" if row[i] is not None else None
                for i in id_positions
            ]
            batch.append(row + globals_ + meta)

            if len(batch) >= BATCH_SIZE:
                cursor.executemany(sql, batch)
                connection.commit()
                total += len(batch)
                print(f"    ...{total} rows")
                batch = []

        if batch:
            cursor.executemany(sql, batch)
            connection.commit()
            total += len(batch)

    print(f"  ods.{table}: {total} rows")


def main():
    connection = pyodbc.connect(CONNECTION_STRING)

    for city_name, (city_id, country_code, country_name) in CITIES.items():
        city_dir = RAW_DIR / city_name
        if not city_dir.exists():
            print(f"Skipping {city_name}: folder not found")
            continue

        print(f"Loading {city_name} (city_id={city_id}, country={country_name})")
        for file_path in sorted(city_dir.glob("*.txt")):
            load_file(connection, city_id, country_code, country_name, file_path)

    connection.close()
    print("Done.")


if __name__ == "__main__":
    main()