import duckdb
import time
import os
from typing import Dict, Any, List, Tuple

class BigQueryMock:
    """
    Simulates Google Cloud BigQuery using DuckDB.
    Maintains schemas, runs complex GoogleSQL queries, and evaluates cost metrics.
    """
    def __init__(self, db_path: str = ":memory:"):
        self.conn = duckdb.connect(database=db_path)
        self.tables: Dict[str, List[Dict[str, str]]] = {}

    def load_table(self, table_name: str, csv_or_json_path: str, format_type: str = "csv") -> bool:
        """Loads data files (CSV/JSON) into DuckDB schemas to simulate BigQuery datasets."""
        try:
            if format_type == "csv":
                self.conn.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM read_csv_auto('{csv_or_json_path}')")
            elif format_type == "json":
                self.conn.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM read_json_auto('{csv_or_json_path}')")
            else:
                return False
                
            # Introspect column schemas
            schema_info = self.conn.execute(f"DESCRIBE {table_name}").fetchall()
            self.tables[table_name] = [{"column": col[0], "type": col[1]} for col in schema_info]
            return True
        except Exception as e:
            print(f"[BQ ERROR] Failed to ingest table {table_name}: {e}")
            return False

    def load_records(self, table_name: str, records: List[Dict[str, Any]]) -> bool:
        """Loads in-memory records (from REST endpoints) directly to DuckDB tables."""
        if not records:
            return False
        try:
            # Create table based on first record schema
            columns = list(records[0].keys())
            cols_def = ", ".join([f"{col} VARCHAR" for col in columns])
            self.conn.execute(f"CREATE OR REPLACE TABLE {table_name} ({cols_def})")
            
            # Insert values using parameterized inputs
            placeholders = ", ".join(["?" for _ in columns])
            insert_query = f"INSERT INTO {table_name} VALUES ({placeholders})"
            
            rows = [list(rec.values()) for rec in records]
            self.conn.executemany(insert_query, rows)
            
            # Introspect schema details
            schema_info = self.conn.execute(f"DESCRIBE {table_name}").fetchall()
            self.tables[table_name] = [{"column": col[0], "type": col[1]} for col in schema_info]
            return True
        except Exception as e:
            print(f"[BQ ERROR] In-memory insert failed on table {table_name}: {e}")
            return False

    def get_schema(self) -> Dict[str, List[Dict[str, str]]]:
        """Exposes catalog schema maps for data discovery agents."""
        return self.tables

    def run_query(self, sql: str) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """
        Executes GoogleSQL analytics and calculates query telemetry metrics.
        Estimates bytes scanned, query latency, and billing charges.
        """
        t0 = time.time()
        
        estimated_bytes_scanned = 0
        for table in self.tables:
            if table in sql:
                try:
                    count_res = self.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                    cols = len(self.tables[table])
                    estimated_bytes_scanned += count_res[0] * cols * 8 # 8 bytes per cell approximation
                except Exception:
                    estimated_bytes_scanned += 1024 # default floor limit
                    
        try:
            res = self.conn.execute(sql)
            columns = [desc[0] for desc in res.description]
            rows = res.fetchall()
            
            # Convert list matrices to dictionaries
            data = [dict(zip(columns, row)) for row in rows]
            latency = time.time() - t0
            
            # BigQuery developer flat-rate charges $5 per TB scanned
            cost_usd = estimated_bytes_scanned * (5.0 / 1e12)
            # Minimum BQ pricing charges for 10MB scanning volume
            cost_usd = max(cost_usd, 10 * 1024 * 1024 * (5.0 / 1e12))
            
            metrics = {
                "latency_sec": round(latency, 4),
                "bytes_scanned": estimated_bytes_scanned,
                "bytes_billed_mb": round(max(estimated_bytes_scanned, 10*1024*1024) / (1024*1024), 2),
                "cost_usd": round(cost_usd, 8),
                "row_count": len(rows)
            }
            return data, metrics
        except Exception as e:
            raise RuntimeError(f"BigQuery engine execution failed: {str(e)}")

    def close(self):
        self.conn.close()
