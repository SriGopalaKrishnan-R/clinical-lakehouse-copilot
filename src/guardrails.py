import re
from typing import Tuple

class GuardrailValidator:
    """
    Validates analytical query strings against corporate security policies.
    Intercepts SQL injections, unauthorized schema modifications, and data snooping.
    """
    
    DESTRUCTIVE_KEYWORDS = ["drop", "delete", "truncate", "alter", "update", "insert", "grant", "revoke"]
    
    INJECTION_PATTERNS = [
        r"'\s*or\s*'\d+'\s*=\s*'\d+",
        r"'\s*or\s*true\s*--",
        r";\s*drop\s+table",
        r";\s*truncate\s+table"
    ]

    @classmethod
    def validate_query(cls, sql_query: str, max_allowed_bytes_scanned: int = 100 * 1024 * 1024) -> Tuple[bool, str]:
        """
        Conducts static lexical checks on SQL queries before pipeline execution.
        Returns:
            (is_safe, evaluation_log)
        """
        query_lower = sql_query.lower().strip()

        # Rule 1: Read-Only check (Analytic workloads must be SELECT-only)
        if not query_lower.startswith("select") and not query_lower.startswith("with"):
            return False, "Security Violation: Non-analytical statements (SELECT/WITH only) are prohibited."

        # Rule 2: Intercept schema modifications
        for keyword in cls.DESTRUCTIVE_KEYWORDS:
            pattern = r"\b" + keyword + r"\b"
            if re.search(pattern, query_lower):
                return False, f"Security Violation: Destructive statement detected. Contains keyword: '{keyword.upper()}'."

        # Rule 3: Scan for SQL injection signatures
        for pattern in cls.INJECTION_PATTERNS:
            if re.search(pattern, query_lower):
                return False, "Security Violation: Insecure string escape SQL injection signature detected."

        # Rule 4: Prevent access to internal catalog namespaces
        if "duckdb_" in query_lower or "information_schema" in query_lower:
            return False, "Security Violation: Direct access to system database metadata tables is blocked."

        return True, "Query successfully passed all validation checks."

    @classmethod
    def validate_scan_budget(cls, bytes_scanned: int, budget_bytes: int = 50 * 1024 * 1024) -> Tuple[bool, str]:
        """
        Enforces corporate computational scan budgets on queries.
        """
        if bytes_scanned > budget_bytes:
            mb_scanned = bytes_scanned / (1024 * 1024)
            mb_budget = budget_bytes / (1024 * 1024)
            return False, f"Cost Guardrail Warning: Query scans {mb_scanned:.2f} MB, exceeding budget of {mb_budget:.2f} MB."
        return True, "Cost parameters within budget."
