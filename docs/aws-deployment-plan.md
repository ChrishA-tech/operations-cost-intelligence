# AWS deployment plan - plan only, nothing deployed

Status: plan only. No AWS account has been used, nothing has been
deployed and no spend has been incurred. Deployment needs the account
owner to approve the account, region, budget cap and teardown date first.

## Target architecture

| Layer | Service | Purpose |
|---|---|---|
| Schedule | EventBridge Scheduler | Daily refresh trigger |
| Compute | Lambda (Python 3.12, container or zip) | Run the live pipeline and Power BI star schema builder |
| Storage | S3 (versioned, public access blocked, SSE) | Pipeline outputs, star schema CSV files, manifest |
| Catalogue | Glue Data Catalog plus Athena | SQL checks over the star schema in S3 |
| Secrets | None needed | Carbon Intensity and Open-Meteo need no API keys |
| Logs and alarms | CloudWatch Logs, metric alarm on Lambda errors | Loud failure visibility, 14 day retention |
| Infrastructure as code | SAM template in repo, reviewed before deploy | Repeatable deploy and teardown |

Power BI Service refresh would read the star schema CSV files from S3
through a gateway or a scheduled copy step. That step is designed here,
not implemented, and needs a Power BI workspace decision first.

## Cost shape

Lambda, EventBridge and S3 at one run per day sit inside or near the
AWS free tier. Athena is pay per query scanned and is the only metered
risk, so queries stay on the small star schema partitions. A budget
alarm at a low monthly cap is part of the plan, set before first deploy.

## Deployment checklist, in order

1. Account owner approves account, region (eu-west-2 London), budget cap
   and teardown date.
2. SAM template reviewed: least-privilege IAM scoped to one bucket,
   no public access, log retention set.
3. Deploy to a dev stack, run once, verify S3 outputs and manifest
   against local live run metrics.
4. CloudWatch alarm test: force a source failure in dev and confirm the
   alarm fires. No fallback data at any layer.
5. Only then schedule daily runs. Record stack name, bucket and first
   successful run in the README as deployed evidence.
6. Teardown: delete the stack and bucket contents on the agreed date,
   or keep running only with a named owner and budget.

## Honest limits

- Until step 5 evidence exists, the correct claim is AWS-ready plan,
  not deployed on AWS.
- Open-Meteo rate limits apply in Lambda exactly as locally; the
  pipeline already fails loudly on HTTP 429 rather than serving stale
  data as live.
- Power BI Service refresh from S3 is not native for CSV files without
  a gateway or copy step, so that integration is a separate decision.
