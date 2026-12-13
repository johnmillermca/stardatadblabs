"""
mask_text — high-performance Flink Python ScalarFunction for PII masking.

Design goals
------------
* Zero JVM round-trips — registered as a pure Python ScalarFunction; Flink
  runs it directly in the Python worker process alongside task-slot execution.
* No locks, no shared state — every method is stateless so the function is
  safe under arbitrary parallelism (Flink may run many instances concurrently).
* Pre-compiled regex objects are module-level constants — compiled once at
  worker startup, reused for every row (no per-row re.compile overhead).
* Operates on Python str — avoids bytes ↔ str conversions for STRING columns.

Masking strategies
------------------
  mask_type="full"      →  "***"                       (default)
  mask_type="partial"   →  "AB**...(*N chars*)...YZ"   keep first/last 2 chars
  mask_type="email"     →  "a***@domain.com"            safe for display
  mask_type="phone"     →  "***-***-1234"               keep last 4 digits
  mask_type="hash"      →  SHA-256 hex (deterministic)  for join/analytics

Registration in Flink SQL
-------------------------
  CREATE FUNCTION IF NOT EXISTS mask_text AS
    'manifests.etl-api.app.udfs.mask.MaskText'
  LANGUAGE PYTHON;

  -- Then use it in a Columns transform:
  mask_text(EMAIL) AS EMAIL
  mask_text(PHONE, 'phone') AS PHONE
  mask_text(EMAIL, 'email') AS EMAIL
  mask_text(SSN, 'hash') AS SSN_TOKEN
"""
from __future__ import annotations

import hashlib
import re
from typing import Optional

# Pre-compiled patterns — module-level, computed once per worker process.
_DIGIT_RE = re.compile(r"\d")
_NON_DIGIT_RE = re.compile(r"\D")


class MaskText:
    """
    Flink Python ScalarFunction: mask_text(value [, mask_type]).

    Flink auto-detects open() / close() / eval() without requiring the
    pyflink.table.udf.ScalarFunction base class when registered via
    CREATE FUNCTION … LANGUAGE PYTHON.  We keep it as a plain class so
    there is no pyflink import at definition time — the ETL API server
    itself does not have pyflink installed; only the Flink Python worker
    needs it at runtime.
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
        """Replace the entire value with '***'."""
        return "***"

    @staticmethod
    def _partial(value: str) -> str:
        """
        Keep the first and last 2 characters, replace the middle with '*'.
        Values shorter than 5 characters are fully masked.
        """
        n = len(value)
        if n < 5:
            return "***"
        return value[:2] + "*" * (n - 4) + value[-2:]

    @staticmethod
    def _email(value: str) -> str:
        """
        Mask an email address: a***@domain.com
        If there is no '@', treat it as a full mask.
        """
        at = value.find("@")
        if at <= 0:
            return "***"
        local = value[:at]
        domain = value[at:]          # includes the '@'
        masked_local = local[0] + "***"
        return masked_local + domain

    @staticmethod
    def _phone(value: str) -> str:
        """
        Keep only the last 4 digits; mask everything else.
        '(555) 867-5309' → '***-***-5309'
        Values with fewer than 4 digits are fully masked.
        """
        digits = _DIGIT_RE.sub("", value)   # strip non-digits — wait, we want digits
        # Actually: extract all digits, keep last 4
        digits = "".join(c for c in value if c.isdigit())
        if len(digits) < 4:
            return "***"
        last4 = digits[-4:]
        return f"***-***-{last4}"

    @staticmethod
    def _hash(value: str) -> str:
        """
        SHA-256 hex digest — deterministic, allows downstream joins/analytics
        without exposing the original value.
        """
        return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()
