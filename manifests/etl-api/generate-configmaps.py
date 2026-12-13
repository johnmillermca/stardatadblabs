#!/usr/bin/env python3
"""
generate-configmaps.py — Regenerates manifests/etl-api/configmaps.yaml from source.

Run this script whenever any app/*.py file changes.
It is the ONLY way configmaps.yaml should be updated — never edit it by hand.

Usage:
    python3 manifests/etl-api/generate-configmaps.py

The script reads each Python source file from app/ and writes a Kubernetes
ConfigMap YAML block so the running pods always reflect the source files in git.
ArgoCD then syncs the generated configmaps.yaml to the cluster automatically.
"""
import os
import textwrap

HERE = os.path.dirname(os.path.abspath(__file__))
APP  = os.path.join(HERE, "app")
OUT  = os.path.join(HERE, "configmaps.yaml")

# ---------------------------------------------------------------------------
# Map: configmap-name → relative path inside app/
# Order matters — this is the order they appear in configmaps.yaml.
# ---------------------------------------------------------------------------
CONFIGMAPS = [
    # name                          source file (relative to app/)
    ("etl-api-github-config",       None),              # static, no source file
    ("etl-api-flink-etl-router",    "routers/flink_etl.py"),
    ("etl-api-sql-generator",       "sql_generator.py"),
    ("etl-api-schemas",             "schemas.py"),
    ("etl-api-models",              "models.py"),
    ("etl-api-main",                "main.py"),
    ("etl-api-connections-router",  "routers/connections.py"),
    ("etl-api-flink-client",        "flink_client.py"),
    ("etl-api-github-client",       "github_client.py"),
    ("etl-api-doris-client",        "doris_client.py"),
    ("etl-api-cdc-router",          "routers/cdc.py"),
    ("etl-api-sqlmesh-router",      "routers/sqlmesh_etl.py"),
]

# ---------------------------------------------------------------------------
# Static blocks (configmaps with no corresponding source file)
# ---------------------------------------------------------------------------
STATIC_BLOCKS = {
    "etl-api-github-config": """\
apiVersion: v1
data:
  reviewer_users: ""
  reviewer_teams: ""
kind: ConfigMap
metadata:
  labels:
    app: etl-api
  name: etl-api-github-config
  namespace: prod
""",
}


def _indent(text: str, spaces: int = 4) -> str:
    """Indent every non-empty line with `spaces` spaces for YAML literal block."""
    prefix = " " * spaces
    return "\n".join(prefix + line if line else "" for line in text.splitlines())


def _configmap_block(name: str, filename: str, content: str) -> str:
    """Return a single ConfigMap YAML block for one source file."""
    indented = _indent(content)
    return (
        f"apiVersion: v1\n"
        f"data:\n"
        f"  {filename}: |\n"
        f"{indented}\n"
        f"kind: ConfigMap\n"
        f"metadata:\n"
        f"  name: {name}\n"
        f"  namespace: prod\n"
    )


def generate() -> None:
    blocks = []

    for cm_name, rel_path in CONFIGMAPS:
        if rel_path is None:
            # Static block — no source file
            blocks.append(STATIC_BLOCKS[cm_name])
            continue

        src_path = os.path.join(APP, rel_path)
        if not os.path.exists(src_path):
            print(f"  WARNING: {src_path} not found — skipping {cm_name}")
            continue

        with open(src_path, "r") as f:
            content = f.read()

        filename = os.path.basename(rel_path)
        blocks.append(_configmap_block(cm_name, filename, content))
        print(f"  ✓  {cm_name}  ←  app/{rel_path}")

    output = "---\n".join(blocks)
    with open(OUT, "w") as f:
        f.write(output)

    print(f"\nWrote {OUT}  ({len(output.splitlines())} lines, {len(blocks)} configmaps)")


if __name__ == "__main__":
    print(f"Generating {OUT} from app/ source files...\n")
    generate()
