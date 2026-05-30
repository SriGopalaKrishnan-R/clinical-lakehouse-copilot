import os
import csv
from typing import Dict, Any, List

class ClinicalBeamPipelineRunner:
    """
    Simulates Google Cloud Dataflow running an Apache Beam ETL pipeline.
    Parses messy patient cohort logs, handles formatting errors via a Dead-Letter Queue,
    and loads structured patient matrices into BigQuery.
    """
    def __init__(self, raw_path: str, clean_path: str, bq_client: Any):
        self.raw_path = raw_path
        self.clean_path = clean_path
        self.bq = bq_client

    def run_etl_pipeline(self) -> Dict[str, Any]:
        """
        Executes the ETL batch flow.
        1. [Beam.ReadFromText] Ingests CSV cohort records.
        2. [Beam.ParDo] Validate integer age fields and clean NULL fields.
        3. [Beam.Filter] Route corrupt rows to Dead-Letter Queue.
        4. [Beam.WriteToText] Write clean analytical outcomes to filesystem.
        5. [Beam.LoadTable] Stream clean patient cohorts into BigQuery.
        """
        if not os.path.exists(self.raw_path):
            raise FileNotFoundError(f"Source raw patient data file {self.raw_path} not found.")

        records_read = 0
        records_written = 0
        records_dropped = 0
        dlq_records = []
        clean_records = []

        with open(self.raw_path, mode='r', newline='', encoding='utf-8') as f:
            reader = csv.reader(f)
            header = next(reader)
            
            # Identify columns
            # Expected schema: patient_id, name, age, primary_condition, location
            col_map = {col: i for i, col in enumerate(header)}
            
            for line_num, row in enumerate(reader, 2):
                records_read += 1
                try:
                    # Validate row width
                    if len(row) < len(header):
                        raise ValueError(f"Incomplete CSV row width: got {len(row)} cols, expected {len(header)}")
                        
                    # Extract fields
                    pid = row[col_map["patient_id"]].strip()
                    name = row[col_map["name"]].strip()
                    age_str = row[col_map["age"]].strip()
                    cond = row[col_map["primary_condition"]].strip()
                    loc = row[col_map["location"]].strip()
                    
                    if not pid or not name or not cond:
                        raise ValueError("Missing mandatory values for patient_id, name or primary_condition")
                        
                    # Parse and clean age
                    if not age_str or age_str.lower() == "null":
                        age = 45 # Default median age
                    else:
                        age = int(age_str)
                        if age < 0 or age > 120:
                            raise ValueError(f"Invalid age boundary: {age}")
                            
                    clean_record = {
                        "patient_id": pid,
                        "name": name,
                        "age": str(age),
                        "primary_condition": cond,
                        "location": loc
                    }
                    clean_records.append(clean_record)
                    records_written += 1
                except Exception as e:
                    records_dropped += 1
                    dlq_records.append({
                        "line_number": line_num,
                        "raw_row": ",".join(row),
                        "error_message": str(e)
                    })

        # Save clean cohort data
        os.makedirs(os.path.dirname(self.clean_path), exist_ok=True)
        with open(self.clean_path, mode='w', newline='', encoding='utf-8') as f_out:
            if clean_records:
                writer = csv.DictWriter(f_out, fieldnames=list(clean_records[0].keys()))
                writer.writeheader()
                writer.writerows(clean_records)

        # Save DLQ file
        dlq_path = self.clean_path + ".dlq"
        with open(dlq_path, mode='w', encoding='utf-8') as f_dlq:
            import json
            json.dump(dlq_records, f_dlq, indent=2)

        # Load clean table to BigQuery
        success = self.bq.load_table(
            table_name="patient_cohort",
            csv_or_json_path=self.clean_path,
            format_type="csv"
        )

        return {
            "pipeline_status": "SUCCESS" if success else "FAILED",
            "records_read": records_read,
            "records_written": records_written,
            "records_dropped": records_dropped,
            "dlq_file_path": dlq_path,
            "destination_table": "patient_cohort",
            "execution_steps": [
                "1. [Beam.ReadFromText] Read CSV logs from landing GCS bucket",
                "2. [Beam.Filter] Route rows lacking mandatory keys or invalid widths to DLQ",
                "3. [Beam.ParDo] Parse and clamp customer age, defaulting empty profiles to median",
                "4. [Beam.WriteToText] Write clean records to analytical GCS location",
                "5. [Beam.LoadTable] Load structured collections into BigQuery target dataset"
            ]
        }
