"""
PostgreSQL Data Ingestion Script

Reads CSV files and dynamically creates tables and inserts data into PostgreSQL.
Follows Single Responsibility Principle - each function has one purpose.
"""

import csv
import os
import sys
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2 import sql


def get_db_connection():
    """Create and return a database connection."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "platform"),
        user=os.getenv("POSTGRES_USER", "platform"),
        password=os.getenv("POSTGRES_PASSWORD", "platform123"),
    )


def infer_column_type(values: list[str]) -> str:
    """Infer PostgreSQL column type from sample values."""
    # Remove empty strings for type inference
    non_empty = [v for v in values if v.strip()]
    if not non_empty:
        return "TEXT"

    # Check if all values are integers
    try:
        for v in non_empty:
            int(v)
        return "INTEGER"
    except ValueError:
        pass

    # Check if all values are floats
    try:
        for v in non_empty:
            float(v)
        return "DECIMAL(10,2)"
    except ValueError:
        pass

    # Check if values look like timestamps
    if any(":" in v and "-" in v for v in non_empty):
        return "TIMESTAMP"

    return "TEXT"


def read_csv_file(filepath: Path) -> tuple[list[str], list[list[str]]]:
    """Read CSV file and return headers and rows."""
    with open(filepath, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        headers = next(reader)
        rows = list(reader)
    return headers, rows


def create_table(
    cursor, table_name: str, headers: list[str], rows: list[list[str]]
) -> None:
    """Create a PostgreSQL table based on CSV structure."""
    # Infer column types from data
    column_types = []
    for i, header in enumerate(headers):
        values = [row[i] for row in rows if i < len(row)]
        col_type = infer_column_type(values)

        # Special handling for 'id' columns - make them primary key
        if header.lower() == "id":
            column_types.append(f"{header} {col_type} PRIMARY KEY")
        else:
            column_types.append(f"{header} {col_type}")

    # Build and execute CREATE TABLE statement
    create_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(column_types)})"
    cursor.execute(create_sql)
    print(f"Created table: {table_name}")


def insert_data(
    cursor, table_name: str, headers: list[str], rows: list[list[str]]
) -> None:
    """Insert rows into the specified table."""
    if not rows:
        return

    # Build INSERT statement with placeholders
    columns = sql.SQL(", ").join([sql.Identifier(h) for h in headers])
    placeholders = sql.SQL(", ").join([sql.Placeholder()] * len(headers))

    insert_sql = sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
        sql.Identifier(table_name), columns, placeholders
    )

    # Insert each row
    for row in rows:
        # Convert empty strings to None
        values = [v if v.strip() else None for v in row]
        cursor.execute(insert_sql, values)

    print(f"Inserted {len(rows)} rows into: {table_name}")


def process_csv_file(cursor, filepath: Path) -> None:
    """Process a single CSV file - create table and insert data."""
    table_name = filepath.stem  # Use filename without extension as table name
    headers, rows = read_csv_file(filepath)
    create_table(cursor, table_name, headers, rows)
    insert_data(cursor, table_name, headers, rows)


def main() -> None:
    """Main entry point - process all CSV files in the data directory."""
    data_dir = Path(os.getenv("DATA_DIR", "/data"))

    if not data_dir.exists():
        print(f"Data directory not found: {data_dir}")
        sys.exit(1)

    csv_files = list(data_dir.glob("*.csv"))
    if not csv_files:
        print(f"No CSV files found in: {data_dir}")
        sys.exit(1)

    print(f"Found {len(csv_files)} CSV files to process")

    try:
        conn = get_db_connection()
        conn.autocommit = True
        cursor = conn.cursor()

        for csv_file in sorted(csv_files):
            print(f"\nProcessing: {csv_file.name}")
            process_csv_file(cursor, csv_file)

        cursor.close()
        conn.close()
        print("\nData ingestion completed successfully!")

    except psycopg2.Error as e:
        print(f"Database error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
