# curl examples (alternative to Postman)

```bash
export PREFECT_API_URL="https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>"
export PREFECT_API_KEY="<your key>"
```

**1. Get deployment details - expect `200`**
```bash
curl -i -H "Authorization: Bearer $PREFECT_API_KEY" \
  "$PREFECT_API_URL/deployments/name/telco-churn-data-pipeline/churn-pipeline-every-2-min"
```

**2. List flow runs (latest 5) - expect `200`**
```bash
curl -i -X POST -H "Authorization: Bearer $PREFECT_API_KEY" -H "Content-Type: application/json" \
  -d '{"sort":"START_TIME_DESC","limit":5}' "$PREFECT_API_URL/flow_runs/filter"
```

**3. Logs - expect `200`**
```bash
curl -i -X POST -H "Authorization: Bearer $PREFECT_API_KEY" -H "Content-Type: application/json" \
  -d '{"sort":"TIMESTAMP_ASC","limit":10}' "$PREFECT_API_URL/logs/filter"
```

**4. Artifacts - expect `200`**
```bash
curl -i -X POST -H "Authorization: Bearer $PREFECT_API_KEY" -H "Content-Type: application/json" \
  -d '{"sort":"CREATED_DESC","limit":10}' "$PREFECT_API_URL/artifacts/filter"
```

**5. Wrong API key - expect `401`**
```bash
curl -i -H "Authorization: Bearer wrong-key" \
  "$PREFECT_API_URL/deployments/name/telco-churn-data-pipeline/churn-pipeline-every-2-min"
```

**6. Unknown deployment - expect `404`**
```bash
curl -i -H "Authorization: Bearer $PREFECT_API_KEY" \
  "$PREFECT_API_URL/deployments/00000000-0000-0000-0000-000000000000"
```

**7. Malformed body - expect `422`**
```bash
curl -i -X POST -H "Authorization: Bearer $PREFECT_API_KEY" -H "Content-Type: application/json" \
  -d '{"limit":"abc"}' "$PREFECT_API_URL/flows/filter"
```

Windows PowerShell users: use `$env:PREFECT_API_KEY="..."` and `curl.exe`, or just use Postman.
