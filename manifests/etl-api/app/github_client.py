"""
GitHub PR client — creates a branch, commits pipeline files, opens a PR.

Repo  : johnmillermca/stardatadblabs
Branch: etl/<job_name>-<timestamp>
Files committed:
  pipelines/<job_name>.json        — canvas definition
  flink/sql/<job_name>.sql         — generated Flink SQL
  deploy/<job_name>.yaml           — FlinkDeployment manifest
"""
from __future__ import annotations

import base64
import json
import logging
import os
from datetime import datetime

import httpx

log = logging.getLogger(__name__)

GITHUB_API         = "https://api.github.com"
GITHUB_REPO        = os.getenv("GITHUB_REPO",         "johnmillermca/stardatadblabs")
GITHUB_TOKEN       = os.getenv("GITHUB_TOKEN",        "")
GITHUB_BASE_BRANCH = os.getenv("GITHUB_BASE_BRANCH",  "main")

# Comma-separated list of GitHub logins (users) to request as reviewers.
# e.g. GITHUB_ETL_REVIEWER_USERS="john.miller,alice.chen"
_REVIEWER_USERS_ENV = os.getenv("GITHUB_ETL_REVIEWER_USERS", "")

# Comma-separated list of GitHub team slugs to request as team reviewers.
# e.g. GITHUB_ETL_REVIEWER_TEAMS="platform-etl-admins,data-engineering"
_REVIEWER_TEAMS_ENV = os.getenv("GITHUB_ETL_REVIEWER_TEAMS", "")


def get_reviewer_config() -> dict:
    """
    Return the parsed reviewer lists from env vars.
    Used by the /reviewers API endpoint so the UI always reflects the same
    source of truth that github_client uses when creating PRs.
    """
    users = [u.strip() for u in _REVIEWER_USERS_ENV.split(",") if u.strip()]
    teams = [t.strip() for t in _REVIEWER_TEAMS_ENV.split(",") if t.strip()]
    return {"users": users, "teams": teams}


def _resolve_reviewer(reviewer: str, config: dict) -> tuple[list[str], list[str]]:
    """
    Given the single reviewer string chosen in the UI, return (users, teams)
    lists to pass to the GitHub PR review-request API.

    Rules:
    - If the value matches a known team slug → put it in teams only.
    - Otherwise treat it as a user login → put it in users only.
    - In both cases also include any extra users/teams from env config that
      are NOT the chosen one (they always get added).
    """
    teams_cfg  = config["teams"]
    users_cfg  = config["users"]

    if reviewer in teams_cfg:
        teams = [reviewer] + [t for t in teams_cfg if t != reviewer]
        users = list(users_cfg)
    else:
        users = [reviewer] + [u for u in users_cfg if u != reviewer]
        teams = list(teams_cfg)

    return users, teams


def _headers() -> dict:
    return {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def _b64(content: str) -> str:
    return base64.b64encode(content.encode()).decode()


def _flink_deployment_yaml(job_name: str, sql: str) -> str:
    safe = job_name.lower().replace("_", "-")
    return f"""apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: {safe}
  namespace: flink
  labels:
    app: etl-studio
    pipeline: {safe}
spec:
  image: flink:1.19-scala_2.12
  flinkVersion: v1_19
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "2"
    execution.checkpointing.interval: 30s
    state.backend: rocksdb
    state.checkpoints.dir: s3://xdatatoiceberg1/checkpoints/{safe}
    high-availability: kubernetes
    high-availability.storageDir: s3://xdatatoiceberg1/ha/{safe}
  serviceAccount: flink
  jobManager:
    resource:
      memory: "1024m"
      cpu: 0.5
  taskManager:
    resource:
      memory: "1024m"
      cpu: 0.5
  job:
    jarURI: local:///opt/flink/lib/flink-sql-runner.jar
    entryClass: org.apache.flink.table.gateway.rest.SqlGatewayEndpoint
    args: []
    parallelism: 1
    upgradeMode: stateless
---
# Generated Flink SQL embedded as ConfigMap
apiVersion: v1
kind: ConfigMap
metadata:
  name: {safe}-sql
  namespace: flink
data:
  pipeline.sql: |
{chr(10).join("    " + line for line in sql.splitlines())}
"""


async def create_pipeline_pr(
    job_name: str,
    reviewer: str,
    nodes: list,
    edges: list,
    generated_sql: str,
    note: str = "",
) -> dict:
    """
    Create a GitHub PR with the pipeline files.
    Returns {"pr_url": str, "branch": str, "pr_number": int}
    """
    if not GITHUB_TOKEN:
        raise ValueError("GITHUB_TOKEN env var not set")

    ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
    branch = f"etl/{job_name.lower().replace('_','-')}-{ts}"
    safe_name = job_name.lower().replace(" ", "_")

    # Files to commit
    files = {
        f"pipelines/{safe_name}.json": json.dumps({
            "name": job_name,
            "nodes": nodes,
            "edges": edges,
            "submitted_at": ts,
            "reviewer": reviewer,
        }, indent=2),
        f"flink/sql/{safe_name}.sql": generated_sql,
        f"deploy/{safe_name.replace('_','-')}.yaml": _flink_deployment_yaml(job_name, generated_sql),
    }

    async with httpx.AsyncClient(timeout=30) as client:

        # 1. Get base branch SHA
        r = await client.get(
            f"{GITHUB_API}/repos/{GITHUB_REPO}/git/ref/heads/{GITHUB_BASE_BRANCH}",
            headers=_headers(),
        )
        r.raise_for_status()
        base_sha = r.json()["object"]["sha"]
        log.info("Base branch %s SHA: %s", GITHUB_BASE_BRANCH, base_sha)

        # 2. Create new branch
        r = await client.post(
            f"{GITHUB_API}/repos/{GITHUB_REPO}/git/refs",
            headers=_headers(),
            json={"ref": f"refs/heads/{branch}", "sha": base_sha},
        )
        r.raise_for_status()
        log.info("Created branch: %s", branch)

        # 3. Commit each file
        for path, content in files.items():
            # Check if file exists (to get its SHA for update)
            existing_sha = None
            check = await client.get(
                f"{GITHUB_API}/repos/{GITHUB_REPO}/contents/{path}",
                headers=_headers(),
                params={"ref": branch},
            )
            if check.status_code == 200:
                existing_sha = check.json().get("sha")

            payload: dict = {
                "message": f"etl: add {path} for pipeline {job_name}",
                "content": _b64(content),
                "branch": branch,
            }
            if existing_sha:
                payload["sha"] = existing_sha

            r = await client.put(
                f"{GITHUB_API}/repos/{GITHUB_REPO}/contents/{path}",
                headers=_headers(),
                json=payload,
            )
            r.raise_for_status()
            log.info("Committed: %s", path)

        # 4. Open PR
        cfg = get_reviewer_config()
        req_users, req_teams = _resolve_reviewer(reviewer, cfg)

        reviewer_label = reviewer
        pr_body = (
            f"## Flink ETL Pipeline: `{job_name}`\n\n"
            f"{note or 'Auto-generated by StarData ETL Studio.'}\n\n"
            f"**Reviewer:** {reviewer_label}\n"
            f"**Submitted:** {ts} UTC\n"
            f"**Blocks:** {len(nodes)}  **Connections:** {len(edges)}\n\n"
            f"### Files\n"
            f"- `pipelines/{safe_name}.json` — canvas definition\n"
            f"- `flink/sql/{safe_name}.sql` — generated Flink SQL\n"
            f"- `deploy/{safe_name.replace('_','-')}.yaml` — FlinkDeployment YAML\n\n"
            f"### Next steps\n"
            f"1. Review the SQL and FlinkDeployment YAML\n"
            f"2. Approve and merge → ArgoCD deploys the job to the `flink` namespace\n"
            f"3. Data flows to `ODS_CACHING.{safe_name}`\n"
        )
        r = await client.post(
            f"{GITHUB_API}/repos/{GITHUB_REPO}/pulls",
            headers=_headers(),
            json={
                "title": f"etl: {job_name} pipeline",
                "body": pr_body,
                "head": branch,
                "base": GITHUB_BASE_BRANCH,
                "draft": False,
            },
        )
        r.raise_for_status()
        pr = r.json()
        pr_number = pr["number"]
        log.info("PR #%s created: %s", pr_number, pr["html_url"])

        # 5. Request reviewers — this is what actually notifies them and
        #    gates the PR on their approval, unlike just mentioning them in the body.
        if req_users or req_teams:
            rr_payload: dict = {}
            if req_users:
                rr_payload["reviewers"] = req_users
            if req_teams:
                rr_payload["team_reviewers"] = req_teams
            rr = await client.post(
                f"{GITHUB_API}/repos/{GITHUB_REPO}/pulls/{pr_number}/requested_reviewers",
                headers=_headers(),
                json=rr_payload,
            )
            if rr.status_code not in (200, 201):
                # Non-fatal: PR exists, reviewer assignment just failed (e.g. user not
                # a collaborator, or team not in org).  Log and continue.
                log.warning(
                    "Could not assign reviewers to PR #%s (HTTP %s): %s",
                    pr_number, rr.status_code, rr.text,
                )
            else:
                log.info(
                    "PR #%s reviewers assigned — users=%s teams=%s",
                    pr_number, req_users, req_teams,
                )

        return {
            "pr_url":    pr["html_url"],
            "pr_number": pr_number,
            "branch":    branch,
        }
