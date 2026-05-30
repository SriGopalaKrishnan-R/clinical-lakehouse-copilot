# GCP Clinical Trial Lakehouse Copilot

The GCP Clinical Trial Lakehouse Copilot is a clinical data orchestration solution designed for medical institutes and healthcare insurers. It automates the ingestion of messy patient cohort files, queries the live public ClinicalTrials.gov registry in real-time, compiles Apache Beam ETL pipelines, and executes secure SQL queries to match patients to active studies.

---

## 🏗️ Architecture

```mermaid
graph TD
    User[Researcher] --> Coordinator[Coordinator Agent]
    Coordinator --> |Decompose Task| SchemaAgent[Schema Agent]
    Coordinator --> |Decompose Task| DataEngineer[Data Engineer Agent]
    Coordinator --> |Decompose Task| GuardrailAgent[Guardrail Agent]
    
    DataEngineer --> |Generates ETL| ApacheBeam[Apache Beam ETL Design]
    DataEngineer --> |Generates SQL| SQLQuery[GoogleSQL Query]
    
    ApacheBeam --> |Run Pipeline| Dataflow[Mock Dataflow Runner]
    SQLQuery --> |Validate Query| GuardrailAgent
    
    GuardrailAgent --> |Scan AST & Keywords| SQLValidator[SQL Injection & Destructive Check]
    
    ClinicalTrialsREST[ClinicalTrials.gov Public API v2] --> |Fetch Real Studies| BQMock[(BigQuery DuckDB Table)]
    Dataflow --> |Ingest cohort.csv| BQMock
    
    SQLValidator --> |Allow Read-Only SELECT| BQMock
    BQMock --> |Return Patient study Matches| User
```

### Specialist Agents
1. **Coordinator Agent**: Decomposes patient search tasks, matches clinical conditions (e.g. Melanoma, Diabetes), and checks if tables must be ingested.
2. **Data Engineer Agent**: Compiles Apache Beam Python codes and generates SQL queries to join cohort tables with trial tables.
3. **Guardrail Agent**: Conducts AST lexical scans to verify queries against security limits.

---

## 🔒 Security Policies & AST Checking

1. **Read-Only Enforcements**: Restricts queries exclusively to `SELECT` or `WITH`. Commands containing destructive SQL (`DROP`, `DELETE`, `TRUNCATE`) are blocked.
2. **SQL Injection Interceptions**: Intercepts typical escape injection attempts.
3. **Internal Catalog Isolation**: Restricts queries from inspection of system namespaces.
4. **Computational budget checking**: Warns if scans exceed target capacities.

---

## ⚙️ Real-World API Data Matcher

- **ClinicalTrials.gov API Client**: Connects directly to the live study API (`https://clinicaltrials.gov/api/v2/studies`), downloading active trials (NCT IDs, titles, phases, conditions, criteria) for medical search conditions.
- **Apache Beam data ingestion**: Processes raw cohort records, replaces missing values (null age replaced with median 45), routes malformed rows to a Dead-Letter Queue (DLQ), and loads clean tables.

---

## 🚀 Execution Guide

### 1. Installation
Install libraries:
```bash
pip install google-generativeai pydantic pandas duckdb
```

### 2. Set Up API Keys (Optional)
If a Gemini API key is configured, the program executes using real LLM calls:
```powershell
$env:GEMINI_API_KEY="your-gemini-key"
```
If no key is set, the system falls back to a local, deterministic agent coordinator that connects to the actual, live ClinicalTrials.gov endpoints.

### 3. Run Verification Scorecard
```bash
python main.py eval
```

### 4. Run Custom Clinical Matching Queries
```bash
python main.py query --prompt "Clean raw patient cohort records and match active clinical trials for Melanoma"
```
Consult logs for Dataflow pipelines, BQ execution statistics, and patient match matrices.
