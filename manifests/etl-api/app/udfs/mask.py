"""
mask_text — Flink Python ScalarFunction for PII masking.

Dynamic design
--------------
A single exported UDF instance handles ALL columns across ALL tables:

  mask_text(col)              -- default full mask  → '***'
  mask_text(col, 'email')     -- email mask         → 'j***@domain.com'
  mask_text(col, 'phone')     -- phone mask         → '***-***-5309'
  mask_text(col, 'partial')   -- partial mask       → 'Jo**...ne'
  mask_text(col, 'hash')      -- SHA-256 token      → 'a3f9...' (for joins)

The eval() signature uses Python type hints so Flink infers the input/output
types dynamically — no hardcoded per-column type declarations needed.
Works identically for CUSTOMERS.EMAIL, ORDERS.CONTACT, any STRING column.

Registration (prepended automatically by sql_generator.py):
  SET 'python.files' = '/opt/flink/lib/mask_udf.zip';
  CREATE FUNCTION IF NOT EXISTS mask_text AS 'mask.mask_text' LANGUAGE PYTHON;
"""
from __future__ import annotations

import hashlib
from typing import Optional

from pyflink.table import DataTypes
from pyflink.table.udf import ScalarFunction, udf


class _MaskText(ScalarFunction):
    """
    Implementation class — not exported directly.
    Flink calls eval() row-by-row in the Python worker process.
    Both arguments are fully dynamic: any STRING column, any strategy.
    """

    def eval(self, value: Optional[str], mask_type: str = "full") -> Optional[str]:
        if value is None:
            return None                     # preserve SQL NULL semantics

        mt = (mask_type or "full").lower().strip()

        if mt == "email":
            return self._email(value)
        if mt == "phone":
            return self._phone(value)
        if mt == "partial":
            return self._partial(value)
        if mt == "hash":
            return self._hash(value)
        # "full" or anything unknown — always mask fully, never leak data
        return "***"

    # ── masking strategies — stateless, no shared state ──────────────────

    @staticmethod
    def _email(value: str) -> str:
        """j***@domain.com — keeps first char + domain."""
        at = value.find("@")
        if at <= 0:
            return "***"
        return value[0] + "***" + value[at:]

    @staticmethod
    def _phone(value: str) -> str:
        """***-***-5309 — keeps last 4 digits only."""
        digits = "".join(c for c in value if c.isdigit())
        if len(digits) < 4:
            return "***"
        return f"***-***-{digits[-4:]}"

    @staticmethod
    def _partial(value: str) -> str:
        """Jo****ne — keeps first 2 and last 2 chars."""
        n = len(value)
        if n < 5:
            return "***"
        return value[:2] + "*" * (n - 4) + value[-2:]

    @staticmethod
    def _hash(value: str) -> str:
        """SHA-256 hex — deterministic token safe for joins/analytics."""
        return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()


# ── Exported UDF instance ─────────────────────────────────────────────────────
# udf() wraps _MaskText() and adds the ._java_user_defined_function() bridge
# that Flink's getPythonFunction() requires when resolving CREATE FUNCTION.
#
# No input_types declared → Flink infers dynamically from eval() type hints.
# This makes mask_text universally applicable:
#   any STRING column, any table, any mask strategy — no recompilation needed.
#
# The exported name 'mask_text' matches CREATE FUNCTION … AS 'mask.mask_text'.
mask_text = udf(
    _MaskText(),
    result_type=DataTypes.STRING(),
)
