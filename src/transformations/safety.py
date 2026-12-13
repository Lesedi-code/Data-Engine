import re


def _strip_sql_comments(sql: str) -> str:
    """Remove -- line comments and /* ... */ block comments from SQL."""
    without_block = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
    without_line = re.sub(r"--[^\n]*", " ", without_block)
    return without_line.strip()


def validate_ai_sql_safety(sql_query: str, target_table: str, target_schema: str = "silver") -> tuple[bool, str]:
    """
    Enterprise Safety Guardrail Shield:
    Ensures AI-generated SQL strictly mutates only the active Silver table, blocks comment obfuscation
    and multi-statement injection, preserves immutable Bronze schemas, and blocks admin commands.
    """
    clean_sql = _strip_sql_comments(sql_query).upper()
    if not clean_sql:
        return False, "Empty SQL statement."

    # 0. Block multi-statement injection (allow single optional trailing semicolon)
    without_literals = re.sub(r"'[^']*'", "''", clean_sql).rstrip().rstrip(";")
    if ";" in without_literals:
        return False, "Security Violation: Multi-statement SQL execution is prohibited."

    # 1. Prohibit destructive schema/database administrative commands
    forbidden_patterns = [
        r"\bDROP\s+SCHEMA\b",
        r"\bDROP\s+DATABASE\b",
        r"\bTRUNCATE\b",
        r"\bATTACH\b",
        r"\bDETACH\b",
        r"\bINSTALL\b",
        r"\bLOAD\b",
        r"\bCOPY\s+.*\s+TO\b",
        r"\bPRAGMA\b",
        r"\bSYSTEM\b",
        r"\bGRANT\b",
        r"\bREVOKE\b",
        r"\bCALL\b",
    ]
    for pattern in forbidden_patterns:
        if re.search(pattern, clean_sql):
            return False, f"Prohibited administrative command detected ({pattern})."

    # 2. Strict Bronze immutability check
    if re.search(
        r"\b(DROP|DELETE|UPDATE|ALTER|INSERT|TRUNCATE|CREATE|MERGE)\s+(?:OR\s+REPLACE\s+)?(?:TABLE\s+)?(?:FROM\s+)?(?:INTO\s+)?BRONZE\.",
        clean_sql,
    ):
        return False, "Security Violation: Bronze schema is immutable and cannot be modified by AI."

    # 3. Target verification: mutations must confine strictly to the active Silver table
    expected_target = f"{target_schema}.{target_table}".upper()
    allowed_targets = {expected_target, target_table.upper()}

    if not re.match(r"^(SELECT|WITH)\b", clean_sql):
        mutation_patterns = [
            r"\bCREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+([A-Z0-9_\.\"]+)",
            r"\bINSERT\s+(?:OR\s+\w+\s+)?INTO\s+([A-Z0-9_\.\"]+)",
            r"\bUPDATE\s+([A-Z0-9_\.\"]+)",
            r"\bDELETE\s+FROM\s+([A-Z0-9_\.\"]+)",
            r"\bALTER\s+TABLE\s+([A-Z0-9_\.\"]+)",
            r"\bDROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?([A-Z0-9_\.\"]+)",
            r"\bMERGE\s+INTO\s+([A-Z0-9_\.\"]+)",
        ]
        matched_target = None
        for pattern in mutation_patterns:
            m = re.search(pattern, clean_sql)
            if m:
                matched_target = m.group(1).replace('"', "").strip()
                break

        if matched_target:
            if matched_target not in allowed_targets:
                return False, f"Target Mismatch: Mutation targets '{matched_target}' instead of '{expected_target}'."
        else:
            return False, f"Target Mismatch: Unrecognized mutation must explicitly target '{expected_target}'."

    return True, "Safe"
