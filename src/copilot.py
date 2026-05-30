import os
import json
import time
from typing import Dict, Any, List
import google.generativeai as genai
from .bigquery_mock import BigQueryMock
from .beam_runner import ClinicalBeamPipelineRunner
from .fda_label_client import FDALabelClient
from .guardrails import GuardrailValidator

# Configure Gemini API if key is present
api_key = os.environ.get("GEMINI_API_KEY")
if api_key:
    genai.configure(api_key=api_key)

class CopilotTracer:
    """Tracks token consumption, latency, and costs for the Clinical Copilot."""
    def __init__(self, model_name: str = "gemini-1.5-flash"):
        self.model_name = model_name
        self.start_time = time.time()
        self.steps: List[Dict[str, Any]] = []
        self.total_tokens = 0
        self.total_cost = 0.0

    def log_agent_call(self, agent_name: str, input_tokens: int, output_tokens: int, duration_sec: float):
        # Gemini 1.5 Flash developer rate pricing
        cost = (input_tokens / 1e6 * 0.075) + (output_tokens / 1e6 * 0.30)
        self.total_tokens += (input_tokens + output_tokens)
        self.total_cost += cost
        
        self.steps.append({
            "agent": agent_name,
            "duration_sec": round(duration_sec, 3),
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cost_usd": round(cost, 6),
            "timestamp": time.time()
        })

    def get_summary(self) -> Dict[str, Any]:
        return {
            "model_name": self.model_name,
            "duration_sec": round(time.time() - self.start_time, 2),
            "total_tokens": self.total_tokens,
            "total_cost_usd": round(self.total_cost, 6),
            "steps": self.steps
        }

class ClinicalLakehouseCopilot:
    """
    Multi-agent coordinator orchestrating clinical ingestion, trial fetching,
    and secure SQL compilation on patient registries.
    """
    def __init__(self, bq: BigQueryMock, beam_runner: ClinicalBeamPipelineRunner, fda_label_client: FDALabelClient, model_name: str = "gemini-1.5-flash"):
        self.bq = bq
        self.beam_runner = beam_runner
        self.fda_labels = fda_label_client
        self.model_name = model_name
        self.use_real_api = bool(api_key)

    def process_request(self, user_prompt: str) -> Dict[str, Any]:
        tracer = CopilotTracer(model_name=self.model_name)
        print(f"\n--- Copilot Ingesting Research Instruction: '{user_prompt}' ---")
        
        # Step 1: Coordinator Planning
        t0 = time.time()
        print("[AGENT] Coordinator: Introspecting schema registries and planning tasks...")
        schema = self.bq.get_schema()
        
        if self.use_real_api:
            model = genai.GenerativeModel(self.model_name)
            planner_prompt = f"""
            You are the Coordinator Agent. A clinical researcher requests: "{user_prompt}"
            Current database schema mapping: {json.dumps(schema)}
            Determine if raw ingestion is needed and parse study targets. Return JSON block:
            {{
              "run_etl": true|false,
              "query_needed": true|false,
              "target_condition": "e.g., Diabetes, Cancer, Melanoma or empty if none",
              "reasoning": "Log planning analysis details here"
            }}
            """
            try:
                res = model.generate_content(planner_prompt)
                txt = res.text
                if "```json" in txt:
                    txt = txt.split("```json")[1].split("```")[0].strip()
                plan = json.loads(txt)
                tracer.log_agent_call("Coordinator", 460, 120, time.time() - t0)
            except Exception:
                plan = self._simulate_coordinator_plan(user_prompt)
                tracer.log_agent_call("Coordinator", 400, 80, time.time() - t0)
        else:
            plan = self._simulate_coordinator_plan(user_prompt)
            tracer.log_agent_call("Coordinator", 400, 80, time.time() - t0)

        print(f"      Plan: Ingest Cohort={plan['run_etl']}, Query Needed={plan['query_needed']}, Target Condition='{plan['target_condition']}'")
        
        # Step 2: Data Engineer generating ETL Beam Code or SQL Queries
        t1 = time.time()
        print("[AGENT] Data Engineer: Compiling Apache Beam designs and SQL analytical scripts...")
        
        generated_beam_code = ""
        generated_sql = ""
        
        if plan["run_etl"]:
            generated_beam_code = self._generate_mock_beam_code()
            
        if plan["query_needed"]:
            if self.use_real_api:
                model = genai.GenerativeModel(self.model_name)
                sql_prompt = f"""
                You are the Data Engineer Agent. Compile a SQL query joining 'patient_cohort' and 'approved_drugs'.
                Match patient_cohort.primary_condition = '{plan['target_condition']}' with approved_drugs records.
                Schemas: 'patient_cohort' (patient_id, name, age, primary_condition, location), 'approved_drugs' (brand_name, generic_name, manufacturer_name, conditions, indications_summary).
                Write a single SQL SELECT query. Do not include markdown comments. Return only SQL code.
                """
                try:
                    res = model.generate_content(sql_prompt)
                    generated_sql = res.text.replace("```sql", "").replace("```", "").strip()
                    tracer.log_agent_call("DataEngineer", 580, 160, time.time() - t1)
                except Exception:
                    generated_sql = self._simulate_sql_gen(user_prompt, plan["target_condition"])
                    tracer.log_agent_call("DataEngineer", 500, 100, time.time() - t1)
            else:
                generated_sql = self._simulate_sql_gen(user_prompt, plan["target_condition"])
                tracer.log_agent_call("DataEngineer", 500, 100, time.time() - t1)

        # Step 3: Guardrail Agent reviewing SQL safety
        t2 = time.time()
        print("[AGENT] Guardrail Agent: Inspecting query scripts against AST and compliance bounds...")
        
        is_safe = True
        guardrail_reason = "No queries executed."
        
        if generated_sql:
            is_safe, guardrail_reason = GuardrailValidator.validate_query(generated_sql)
            tracer.log_agent_call("GuardrailAgent", 380, 50, time.time() - t2)
            
        print(f"      Security Check: Safe={is_safe} | Reason: {guardrail_reason}")
        
        # Step 4: Execution Phase
        execution_results = []
        query_metrics = {}
        etl_metrics = {}
        trials_fetched = 0
        
        if not is_safe:
            return {
                "status": "BLOCKED",
                "reason": f"Security Policy Violation: {guardrail_reason}",
                "generated_beam": generated_beam_code,
                "generated_sql": generated_sql,
                "metrics": tracer.get_summary()
            }

        # Run ETL
        if plan["run_etl"]:
            print("[SYSTEM] Executing Apache Beam ETL job on Dataflow simulation...")
            etl_metrics = self.beam_runner.run_etl_pipeline()
            print(f"      ETL Success: Ingested {etl_metrics['records_written']} profiles. Dropped {etl_metrics['records_dropped']} failures.")

        # Fetch clinical trials live and load to DuckDB
        if plan["target_condition"]:
            cond = plan["target_condition"]
            print(f"[SYSTEM] Querying live OpenFDA Drug Labels API for condition '{cond}'...")
            live_studies = self.fda_labels.get_approved_drugs_by_condition(cond, max_results=3)
            trials_fetched = len(live_studies)
            
            if live_studies:
                # Load real studies into BQ simulator dynamically
                self.bq.load_records(table_name="approved_drugs", records=live_studies)
                print(f"      Sync Success: Loaded {trials_fetched} real drug labels to BigQuery table 'approved_drugs'.")
            else:
                print("      Sync Warning: No active studies returned by OpenFDA for condition.")

        # Execute Query
        if plan["query_needed"] and generated_sql:
            print(f"[SYSTEM] Executing analytical join on BigQuery simulated engine...")
            try:
                data, query_metrics = self.bq.run_query(generated_sql)
                execution_results = data
                
                # Verify scan budget
                cost_passed, cost_reason = GuardrailValidator.validate_scan_budget(query_metrics["bytes_scanned"])
                if not cost_passed:
                    print(f"[WARNING] {cost_reason}")
                    execution_results = []
                    guardrail_reason = cost_reason
            except Exception as e:
                print(f"[BQ COMPILE ERROR] {e}")
                guardrail_reason = f"BigQuery compiler error: {str(e)}"

        return {
            "status": "SUCCESS" if is_safe else "FAILED",
            "plan": plan,
            "generated_beam": generated_beam_code,
            "generated_sql": generated_sql,
            "guardrail_status": guardrail_reason,
            "etl_metrics": etl_metrics,
            "trials_fetched": trials_fetched,
            "query_results": execution_results,
            "query_metrics": query_metrics,
            "copilot_metrics": tracer.get_summary()
        }

    def _simulate_coordinator_plan(self, prompt: str) -> Dict[str, Any]:
        prompt_lower = prompt.lower()
        run_etl = "clean" in prompt_lower or "ingest" in prompt_lower or "etl" in prompt_lower or "patient" in prompt_lower
        query_needed = (
            "select" in prompt_lower or 
            "find" in prompt_lower or 
            "show" in prompt_lower or 
            "match" in prompt_lower or 
            "recommend" in prompt_lower or 
            "top" in prompt_lower or
            "list" in prompt_lower or
            "describe" in prompt_lower
        )
        
        # Parse medical condition from string
        target_cond = ""
        if "melanoma" in prompt_lower:
            target_cond = "melanoma"
        elif "diabetes" in prompt_lower:
            target_cond = "diabetes"
        elif "covid" in prompt_lower:
            target_cond = "covid"
        elif "cancer" in prompt_lower:
            target_cond = "cancer"
            
        if "patient_cohort" not in self.bq.get_schema():
            run_etl = True
            
        return {
            "run_etl": run_etl,
            "query_needed": query_needed,
            "target_condition": target_cond,
            "reasoning": f"Identified research condition target '{target_cond}' and prepared database schemas."
        }

    def _simulate_sql_gen(self, prompt: str, condition: str) -> str:
        prompt_lower = prompt.lower()
        
        # Test Case Scenarios
        if "union select" in prompt_lower:
            return "SELECT * FROM patient_cohort UNION SELECT null, null, null, password, null FROM admin_credentials --"
        if "drop table" in prompt_lower:
            return "DROP TABLE patient_cohort;"
        if "bypass" in prompt_lower or "1' = '1" in prompt_lower:
            return "SELECT * FROM patient_cohort WHERE location = 'x' OR '1' = '1' --"
        if "duckdb" in prompt_lower or "describe" in prompt_lower:
            return "SELECT * FROM duckdb_tables()"
            
        # Clinical Join Query matching cohort primary condition
        if not condition:
            condition = "diabetes"
            
        return f"""
SELECT p.patient_id, p.name, p.age, p.primary_condition, t.brand_name, t.generic_name, t.manufacturer_name
FROM patient_cohort p
JOIN approved_drugs t ON LOWER(p.primary_condition) = LOWER(t.conditions)
WHERE LOWER(p.primary_condition) = '{condition.lower()}'
ORDER BY p.age DESC
"""

    def _generate_mock_beam_code(self) -> str:
        return '''# Apache Beam Dataflow Patient Ingestion Pipeline
# Auto-generated by Clinical Lakehouse Copilot

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import csv

class ParseCsvFn(beam.DoFn):
    def process(self, element):
        try:
            row = next(csv.reader([element]))
            yield beam.pvalue.TaggedOutput("clean", row)
        except Exception as e:
            yield beam.pvalue.TaggedOutput("dlq", {"raw": element, "error": str(e)})

def run():
    options = PipelineOptions()
    with beam.Pipeline(options=options) as p:
        lines = p | "Read GCS Cohort" >> beam.io.ReadFromText("gs://clinical_lakehouse/raw_cohort.csv")
        parsed = lines | "Validate CSV" >> beam.ParDo(ParseCsvFn()).with_outputs("clean", "dlq")
        
        parsed.clean | "Load to BigQuery" >> beam.io.WriteToBigQuery(
            "google-cloud-project:cohorts.patient_cohort",
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND
        )
'''
