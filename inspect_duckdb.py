import duckdb

from src.utils.config_loader import load_config


# Load config
config = load_config()

DB_PATH = config["database"]["path"]


def inspect_database():

    print(f"\nConnecting to DuckDB -> {DB_PATH}")

    conn = duckdb.connect(DB_PATH)

    # =========================
    # SHOW TABLES
    # =========================
    print("\n=== TABLES ===")

    tables = conn.execute("""
        SHOW TABLES
    """).fetchall()

    if not tables:
        print("No tables found.")
        return

    for table in tables:
        print(f"- {table[0]}")

    # =========================
    # INSPECT EACH TABLE
    # =========================
    for table in tables:

        table_name = table[0]

        print(f"\n==============================")
        print(f"TABLE: {table_name}")
        print(f"==============================")

        # Schema
        print("\n--- SCHEMA ---")

        schema = conn.execute(f"""
            DESCRIBE {table_name}
        """).fetchdf()

        print(schema)

        # Row count
        row_count = conn.execute(f"""
            SELECT COUNT(*) FROM {table_name}
        """).fetchone()[0]

        print(f"\nRows: {row_count}")

        # Sample data
        print("\n--- SAMPLE DATA ---")

        sample = conn.execute(f"""
            SELECT * FROM {table_name}
            LIMIT 5
        """).fetchdf()

        print(sample)

    conn.close()

    print("\nDuckDB inspection completed.")


if __name__ == "__main__":
    inspect_database()