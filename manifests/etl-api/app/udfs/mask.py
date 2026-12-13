"""
mask_text — high-performance Flink Python ScalarFunction for PII masking.

Design goals
------------
* Zero JVM round-trips — pure Python ScalarFunction; runs in the Flink
  Python worker process via pemja/py4j (no Java serialization per row).
* No locks, no shared state — stateless, safe under any parallelism level.
* Pre-compiled regex / module-level constants — no per-row setup cost.
* Extends pyflink.table.udf.ScalarFunction — required so Flink's
  PythonFunctionFactory can wrap it into a Java UDF proxy.

Masking strategies
------------------
  mask_type="full"      →  "***"                       (default)
  mask_type="partial"   →  "AB**...(*N chars*)...YZ"   keep first/last 2 chars
  mask_type="email"     →  "a***@domain.com"            safe for display
  mask_type="phone"     →  "***-***-1234"               keep last 4 digits
  mask_type="hash"      →  SHA-256 hex (deterministic)  for join/analytics

Registration in Flink SQL (via SET + CREATE FUNCTION in generated SQL):
  SET 'python.files' = '/opt/flink/lib/mask_udf.zip';
  CREATE FUNCTION IF NOT EXISTS mask_text AS 'mask.MaskText' LANGUAGE PYTHON;
"""
from __future__ import annotations

import hashlib
from typing import Optional

from pyflink.table.udf import ScalarFunction


class MaskText(ScalarFunction):
    """
    Flink Python ScalarFunction: mask_text(value [, mask_type]).

    Registered via CREATE FUNCTION … LANGUAGE PYTHON.
    Flink invokes eval() row-by-row inside the Python worker process.
    """

    def eval(self, value: Optional[str], mask_type: str = "full") -> str:  # noqa: A003
        """
        Parameters
        ----------
        value     : the column value (may be None / SQL NULL → returns None)
        mask_type : one of "full" | "partial" | "email" | "phone" | "hash"
                    defaults to "full"

        Returns the masked string.  Returns None when value is None so that
        NULL semantics are preserved in the output stream.
        """
        if value is None:
            return None  # type: ignore[return-value]  # Flink maps Python None → NULL

        mt = (mask_type or "full").lower().strip()

        if mt == "full":
            return self._full(value)
        if mt == "partial":
            return self._partial(value)
        if mt == "email":
            return self._email(value)
        if mt == "phone":
            return self._phone(value)
        if mt == "hash":
            return self._hash(value)

        # Unknown type — fall back to full mask rather than leaking data
        return self._full(value)

    # ── masking strategies ────────────────────────────────────────────────

    @staticmethod
    def _full(value: str) -> str:
        return "***"

    @staticmethod
    def _partial(value: str) -> str:
        n = len(value)
        if n < 5:
            return "***"
        return value[:2] + "*" * (n - 4) + value[-2:]

    @staticmethod
    def _email(value: str) -> str:
        at = value.find("@")
        if at <= 0:
            return "***"
        return value[0] + "***" + value[at:]

    @staticmethod
    def _phone(value: str) -> str:
        digits = "".join(c for c in value if c.isdigit())
        if len(digits) < 4:
            return "***"
        return f"***-***-{digits[-4:]}"

    @staticmethod
    def _hash(value: str) -> str:
        return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()
