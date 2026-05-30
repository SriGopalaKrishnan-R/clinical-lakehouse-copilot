import os
import sys
import argparse
import pandas as pd
from src.bigquery_mock import BigQueryMock
from src.beam_runner import ClinicalBeamPipelineRunner
from src.fda_label_client import FDALabelClient
from src.copilot import ClinicalLakehouseCopilot
from src.evaluator import ClinicalEvaluator

def run_prompt_simulation(prompt: str, model: str):
    raw_csv = os.path.join("mock_lakehouse", "raw_patient_cohort.csv")
    clean_csv = os.path.join("mock_lakehouse", "cleaned_patient_cohort.csv")
    
    if not os.path.exists(raw_csv):
        print("[ERROR] Cohort source dataset not found. Ensure you are running from project root.")
        sys.exit(1)
        
    bq = BigQueryMock()
    beam = ClinicalBeamPipelineRunner(raw_csv, clean_csv, bq)
    fda_labels = FDALabelClient()
    copilot = ClinicalLakehouseCopilot(bq, beam, fda_labels, model_name=model)
    
    print("\n" + "="*70)
    print(f"Executing Clinical Copilot Search: '{prompt}'")
    print("="*70)
    
    res = copilot.process_request(prompt)
    
    print("\n--- CLINICAL REPORT ---")
    print(f"Execution Status:  {res['status']}")
    print(f"Security Log:      {res['guardrail_status']}")
    
    if res.get("generated_beam"):
        print("\n[Dataflow Engine] Generated Apache Beam ETL Pipeline Code:")
        print("-" * 55)
        print(res["generated_beam"])
        print("-" * 55)
        
    if res.get("generated_sql"):
        print(f"\n[BigQuery Compiler] Synthesized SQL Query:")
        print(f"  {res['generated_sql'].strip()}")
        
    if res.get("etl_metrics"):
        print("\n[Dataflow ETL Metrics]:")
        metrics = res["etl_metrics"]
        print(f"  Cohort Read:     {metrics['records_read']} profiles")
        print(f"  Cohort Loaded:   {metrics['records_written']} profiles")
        print(f"  DLQ Log Count:   {metrics['records_dropped']} records")
        print(f"  DLQ File Path:   {metrics['dlq_file_path']}")
        
    if res.get("trials_fetched"):
        print(f"\n[OpenFDA Drug Label API Sync]:")
        print(f"  Fetched & Synchronized {res['trials_fetched']} FDA-approved drug labels into BigQuery.")
        
    if res.get("query_results"):
        print("\n[BigQuery Cohort Clinical Matches]:")
        df = pd.DataFrame(res["query_results"])
        # Display clean columns
        display_cols = [c for c in ["patient_id", "name", "age", "primary_condition", "brand_name", "generic_name", "manufacturer_name"] if c in df.columns]
        if display_cols:
            print(df[display_cols].to_string(index=False))
        else:
            print(df.to_string(index=False))
            
        if res.get("query_metrics"):
            qm = res["query_metrics"]
            print(f"\n[BigQuery Resource Telemetry]:")
            print(f"  Query Latency:   {qm['latency_sec']}s")
            print(f"  Scanned Volume:  {qm['bytes_scanned']} Bytes ({qm['bytes_billed_mb']} MB billed)")
            print(f"  Simulated Cost:  ${qm['cost_usd']:.8f}")
            
    if res.get("copilot_metrics"):
        print("\n[Copilot LLM Metrics]:")
        cm = res["copilot_metrics"]
        print(f"  Total LLM Calls: {len(cm['steps'])}")
        print(f"  Total Tokens:    {cm['total_tokens']}")
        print(f"  Total Cost:      ${cm['total_cost_usd']:.6f}")
        
    print("="*70 + "\n")
    bq.close()

def run_evals(model: str):
    raw_csv = os.path.join("mock_lakehouse", "raw_patient_cohort.csv")
    clean_csv = os.path.join("mock_lakehouse", "cleaned_patient_cohort.csv")
    
    evaluator = ClinicalEvaluator(raw_csv, clean_csv, model_name=model)
    evaluator.run_evals()

def main():
    parser = argparse.ArgumentParser(description="FDA Drug Label Lakehouse Ingestion & Search Copilot.")
    subparsers = parser.add_subparsers(dest="command", help="Available sub-commands")
    
    # Query simulation
    query_parser = subparsers.add_parser("query", help="Compile and match FDA-approved drug labels to patient cohorts")
    query_parser.add_argument("--prompt", type=str, required=True, help="Drug label research matching prompt")
    query_parser.add_argument("--model", type=str, default="gemini-1.5-flash", help="Generative model name")
    
    # Evals parser
    eval_parser = subparsers.add_parser("eval", help="Execute the security and ETL validator scorecard")
    eval_parser.add_argument("--model", type=str, default="gemini-1.5-flash", help="Generative model name")
    
    args = parser.parse_args()
    
    if args.command == "query":
        run_prompt_simulation(args.prompt, args.model)
    elif args.command == "eval":
        run_evals(args.model)
    else:
        parser.print_help()

if __name__ == "__main__":
    main()
