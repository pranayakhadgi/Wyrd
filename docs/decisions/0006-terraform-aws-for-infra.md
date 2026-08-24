# ADR-0006: Terraform + AWS for Infrastructure

**Project:** Wyrd  
**Date:** 2026-08-19  
**Status:** Accepted

---

## Context

Wyrd's Phase 3 requires a cloud deployment to run at scale and generate the data sets needed for the research paper. The deployment must be:

- **Reproducible:** any team member can spin up or tear down a full environment
- **Cheap to iterate:** environments are short-lived; not always-on
- **AWS-hosted:** the research institution has AWS credits available

IaC tools considered:

| Tool | Strengths | Weaknesses |
|------|-----------|------------|
| **Terraform** | Mature, large provider ecosystem, declarative, state-file model | State management overhead (S3 + DynamoDB lock needed) |
| Pulumi | Familiar TypeScript API | Less mature, smaller community |
| AWS CDK | Native AWS constructs | Tied to AWS; overkill for simple ECS + RDS setup |
| Raw CloudFormation | No external tooling | Verbose YAML, slow feedback loop |
| fly.io / Render | Zero-ops | Less control; not AWS credits compatible |

## Decision

Use **Terraform (v1.9+)** with the **AWS provider (v5+)** for all cloud infrastructure. Infrastructure code lives in `infra/terraform/`. Remote state is stored in an S3 bucket with a DynamoDB lock table (bootstrapped once per environment).

High-level module structure (Phase 3):

```
infra/terraform/
  modules/
    network/      VPC, subnets, security groups
    database/     RDS Postgres 16 (wyrd db)
    messaging/    Amazon MQ for ActiveMQ / self-hosted NATS on ECS
    workers/      ECS Fargate task definitions (worker-node, worker-go)
    orchestrator/ ECS Fargate service (orchestrator)
  environments/
    dev/          Minimal sizing for dev/research runs
    prod/         Full sizing for paper data collection
```

## Consequences

**Gains:**
- Full environment reproducibility — `terraform apply` spins up everything from scratch
- AWS credits cover the cost; ECS Fargate means no EC2 instance management
- Declarative state enables drift detection and safe incremental changes
- Supports the research workflow: spin up → run experiment → collect data → tear down

**Trade-offs accepted:**
- State file must be bootstrapped manually the first time (S3 bucket + DynamoDB table)
- Terraform plan/apply cycle is slower than `docker compose up` for local iteration — local dev always uses Docker Compose
- AWS lock-in for Phase 3; acceptable given available credits and research timeline
