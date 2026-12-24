# Subscription Hub — Multi-Tenant AI Log Triage & FinOps Compressor

Synthetic telco and digital-media portfolio for **subscription-hub**. Two customers, **nova-telecom** and **apex-media**, each with **prod** and **uat**. The compressor turns a CloudWatch pull into a tenant-scoped root-cause packet and records which model the SLA tier is allowed to spend.

The local path runs on the Python standard library. It reads `data/sample_cloudwatch_logs.json` and writes `data/sample_rca_output.json`. No AWS account and no pip install.

## Business Problem & SLA Impact

Subscription Hub provisions consumer subscriptions for more than one customer on shared infrastructure. Nova Telecom production sits in `us-east-1`. Apex Media production sits in `eu-west-1`. Both production environments are **Platinum**, with a **15-minute** response commitment. Both UAT environments are **Standard**, with a **240-minute** commitment.

When order `ORD-90412` sticks, the failure itself is a 66-second trace: checkout is accepted, payment is authorized, the MSISDN is held, and `provisioning-api` returns **HTTP 502** on `ActivateSubscription` because the partner edge times out. The order ends in `PROVISIONING_FAILED`. The same signature already fired eight times across the preceding day, and a second signature (`catalog-service` `UpstreamTimeout`) fired twice. The log group also contains healthy orders from both customers.

Mean time to resolve slips when that filtering happens by hand. The 15-minute clock is spent scrolling, and a pasted export can mix Nova production with Apex or with UAT. The compressor does the scoping before anyone opens a ticket or calls a model: one tenant, one identifier, the latest execution trace, and a 24-hour count of repeated signatures.

On the `ORD-90412` fixture that produces a packet a delivery engineer can act on inside the Platinum window:

- Payment in the failing trace: **authorized** (the acquirer is not the fault)
- Failing dependency: **provisioning-api / ActivateSubscription / DownstreamTimeout / HTTP 502**, seen **8** times in 24 hours
- Secondary signature: **catalog-service / GetPlan / UpstreamTimeout / HTTP 504**, seen **2** times
- Execution context kept: **8** events, `2026-12-22T13:50:00.500Z` through `2026-12-22T13:51:06.200Z`
- Queue: **P1**

## AI FinOps & SLA-Tier Governance Strategy

`sla_tier` in [`config/tenants.yaml`](config/tenants.yaml) is the control for token allocation and model routing. The compressor reads it before it builds a prompt. A config drift on a known tier stops the run.

| Environment | sla_tier | Response SLA | Model route | Token budget | Context cap |
| --- | --- | --- | --- | --- | --- |
| prod (Nova and Apex) | Platinum | 15 min | sonnet | 4,000 | 12 events |
| uat (Nova and Apex) | Standard | 240 min | haiku-fast | 1,200 | 6 events |

Platinum keeps the higher ceiling because a live customer incident has a 15-minute clock. Standard uses the smaller pool so UAT noise cannot spend the production allocation. Both tiers still go through the same filter. The tier raises or lowers the ceiling. It does not paste raw CloudWatch text into the model.

What is dropped, in order:

1. Other tenants and log groups.
2. Lines that do not match the order, subscriber, MSISDN, or payment id.
3. Lines outside the latest error's trace (five-minute bound).
4. Repeated 24-hour error signatures, which survive as a count, a first-seen, and a last-seen.
5. Oldest context lines, if the compact packet would still exceed `token_budget`.

The byte comparison is the identifier-matched log text versus the compact model payload. Other tenants are removed before that ratio is calculated, so the percentage is compression of the in-scope incident, not a credit for ignoring someone else's traffic.

Measured on `ORD-90412` / nova-telecom / prod:

| | Raw matched log text | Compressed payload |
| --- | ---: | ---: |
| Bytes | 59,760 | 3,825 |
| Estimated input tokens (4 bytes/token) | 14,940 | 957 |
| Reduction | | **93.6%** |

Ten error events collapse to two signatures. The packet stays inside the 4,000-token Platinum budget (957 estimated input tokens). The local CLI records the route to **sonnet** and writes the packet. The Bedrock call itself is the Lambda step in [`docs/aws_architecture.puml`](docs/aws_architecture.puml).

## Security & Decoupled Ingestion Design

Two ingestion paths share one compression pipeline.

- **`--source local`** (default) reads the synthetic fixture. CI uses this path. The workflow grants `contents: read` only, installs no packages, and has no cloud credentials.
- **`--source aws`** calls `fetch_from_cloudwatch_insights()`. The client is `boto3.client("logs", region_name=region)`. The function takes no access key, secret, or session token. boto3 uses the default provider chain: the Lambda execution role in AWS, or an AWS SSO session already present on a workstation. boto3 is imported only on this path.

The identifier is allow-listed (`letters, digits, +, -, _, .`) before it is placed in a Logs Insights query, and the query uses a literal `strcontains` match. The selected log group comes from the tenant record. A line must carry that `tenant_id` and that log group, so a copied id from another customer does not enter the packet. Querying `ORD-90412` against Nova UAT or Apex production exits with code 3 and leaves the previous artifact in place.

The fixture uses reserved 555 MSISDNs and states that the bodies are demo log lines. There is no production extract in this repository.

Least privilege for the deployment role is drawn on the architecture diagram: `logs:StartQuery`, `logs:GetQueryResults`, and `logs:StopQuery` on the tenant log group; `s3:GetObject` on the config object; `s3:PutObject` on the audit prefix; `bedrock:InvokeModel` only for the approved sonnet and haiku profiles.

## End-to-end triage

```mermaid
sequenceDiagram
    autonumber
    actor Eng as Support / Delivery Engineer
    participant GW as Amazon API Gateway
    participant Fn as Lambda compressor
    participant Cfg as S3 tenant config
    participant CW as CloudWatch Logs Insights
    participant LLM as Amazon Bedrock

    Eng->>GW: customer, environment, identifier
    GW->>Fn: Invoke with the execution role
    Fn->>Cfg: Read sla_tier, tenant_id, log group
    Fn->>CW: Query that tenant log group for the identifier
    CW-->>Fn: Matching events for the lookback
    Fn->>Fn: Keep the latest-error trace and count 24h signatures
    alt Platinum prod
        Fn->>LLM: Compressed packet on sonnet
    else Standard uat
        Fn->>LLM: Compressed packet on haiku-fast
    end
    LLM-->>Fn: Root-cause analysis
    Fn->>Fn: Write the packet and token stats to the audit archive
    Fn-->>Eng: Triage response inside the response SLA
```

The local CLI runs the same filter and writes the packet. Model invocation and the S3 audit write are the deployment path above.

## Quickstart

From the repository root, with Python 3.11 or newer:

```bash
python src/log_compressor.py --customer nova-telecom --env prod --id ORD-90412 --source local
```

The same incident resolves through the other business keys on that order:

```bash
python src/log_compressor.py --customer nova-telecom --env prod --id SUB-440219 --source local
python src/log_compressor.py --customer nova-telecom --env prod --id +15551239012 --source local
python src/log_compressor.py --customer nova-telecom --env prod --id PAY-778210 --source local
```

Standard-tier routing (haiku-fast, 240 minutes) on a healthy Nova UAT order:

```bash
python src/log_compressor.py --customer nova-telecom --env uat --id ORD-11002 --source local
```

Optional AWS pull, once boto3 and an ambient role or SSO session are available:

```bash
python src/log_compressor.py --customer nova-telecom --env prod --id ORD-90412 --source aws
```

### Sample output

```text
subscription-hub deterministic log compressor

  source            local
  customer          nova-telecom / prod
  tenant_id         tn-nova-7f3a91
  region            us-east-1
  identifier        ORD-90412 (order_id)
  sla_tier          Platinum  P1  response SLA 15 min
  model route       sonnet
  ingested          60 events
  matched           28 events  (32 excluded by tenant or id)
  dedup             10 errors -> 2 signatures in 24h
  context           8 events
  latest error      2026-12-22T13:51:04.000Z
  observed          DownstreamTimeout HTTP 502 on provisioning-api ActivateSubscription, 8 time(s) in 24h across 2 signature(s).
  payment           authorized
  raw bytes         59,760
  compressed bytes  3,825
  reduction         93.6%
  est. tokens       14,940 -> 957
  token budget      4,000  within budget: true
  wrote             data/sample_rca_output.json
```

The full packet, including both signatures and the eight-line execution context, is in [`data/sample_rca_output.json`](data/sample_rca_output.json). The model-bound body is `llm_payload`. `finops.compressed_bytes` is the UTF-8 size of that object as compact JSON.

## Architecture

[`docs/aws_architecture.puml`](docs/aws_architecture.puml) is the serverless deployment: Support / Delivery Engineer, Amazon API Gateway, the Lambda compressor, the least-privilege IAM execution role, CloudWatch Logs Insights, S3 for the tenant YAML, tier-routed Amazon Bedrock, and the S3 audit archive. Render it with PlantUML or a PlantUML editor extension.

## Extensibility roadmap

**v1 (this repository).** One product, `subscription-hub`. Two customers, two environments each. Local fixture plus an optional Logs Insights adapter. Deterministic windowing, 24-hour signature dedup, and an enforced `sla_tier` route. The CLI writes the RCA packet.

**v2.** Add a sibling under `products` in `config/tenants.yaml` (for example `billing-portal` or `identity-gateway`) using the same customer → environment shape: `tenant_id`, `sla_tier`, response minutes, model tier, token budget, region, log group, and error patterns. Select the product on the request. Dedup, the execution window, and the tier policy stay as they are. The Lambda then sends `llm_payload` to the already-chosen Bedrock tier and attaches the SLA clock to the ticket.

## Layout

| Path | Role |
| --- | --- |
| `config/tenants.yaml` | Tenant registry and FinOps tier policy |
| `data/sample_cloudwatch_logs.json` | 60 synthetic CloudWatch events |
| `data/sample_rca_output.json` | Packet written by the compressor |
| `src/log_compressor.py` | Filter, dedup, SLA routing, FinOps stats |
| `docs/aws_architecture.puml` | Serverless deployment diagram |
| `.github/workflows/ci-validate.yml` | JSON check and credential-free smoke test |

CI runs on `push` and `pull_request`: Python 3.11, `python -m json.tool` on the fixture, then

```bash
python src/log_compressor.py --customer nova-telecom --env prod --id ORD-90412 --source local
```
