# Automated Account Provisioning & Verification Platform

A high-throughput Python framework for programmatic account creation and verification at scale, built to run thousands of end-to-end signups across US and Canada regions from a single country-parameterized codebase. Served 100+ downstream users in production.

> **Note:** This repository is a sanitized, code-only snapshot for portfolio review. All API keys, proxy credentials, generated account data, email/phone datasets, and runtime logs are excluded (see `.gitignore`); credential placeholders read `YOUR_*`. It is not runnable as-is and is published to demonstrate architecture and engineering, not for operation.

## What it does

End-to-end account lifecycle automation: generate an identity, pass the site's bot-defense layer, complete signup, and verify ownership over both email and SMS — concurrently, across a worker pool, with live throughput control and automatic recovery.

## Architecture

```
                ┌──────────────────────────────────────────────┐
   cli.py  ───▶ │  pipeline.py  — per-account state machine     │
dashboard.py    │  (generate → anti-bot → signup → verify)      │
                └───────┬───────────────┬───────────────┬───────┘
                        │               │               │
        ┌───────────────▼──┐   ┌────────▼────────┐   ┌──▼────────────────┐
        │ Anti-bot layer   │   │ Verification    │   │ Throughput control │
        │ pxclient.py      │   │ imap_otp.py     │   │ governor_batch2.py │
        │ clearcaptcha /   │   │ imap_pool.py    │   │ ramp_controller.py │
        │ hero.py (captcha)│   │ sms_queue.py    │   │ tls_supervisor.py  │
        │ tlsclient.py     │   │ sms_provider.py │   │  (adaptive workers,│
        │ tls_supervisor   │   │ numberpool.py   │   │   backpressure)    │
        └──────────────────┘   └─────────────────┘   └────────────────────┘
```

### Core components

| Area | Modules | What it solves |
|------|---------|----------------|
| **Orchestration** | `pipeline.py`, `walmart.py`, `cli.py`, `dashboard.py` | Per-account async state machine; a live terminal dashboard of in-flight workers, success/fail rates, and stage timing |
| **Bot-defense layer** | `pxclient.py`, `tlsclient.py`, `tls_supervisor.py` | Commercial anti-bot (PerimeterX / HUMAN) token handling, backed by a managed `tls-client` pool for JA3/JA4 fingerprint consistency across the session |
| **Captcha** | `hero.py`, `clearcaptcha_client.py` | Multi-provider captcha solving with automatic failover between providers and key rotation |
| **SMS verification** | `sms_provider.py`, `sms_queue.py`, `smsgen.py`, `smsapi.py`, `smsonline.py`, `numberpool.py` | Provider-agnostic SMS layer: rents numbers across carriers, pools and recycles them, and races multiple providers behind one interface. Also supports an SMS-less path |
| **Email OTP** | `imap_otp.py`, `imap_pool.py` | Pooled IMAP inbox reads to extract one-time codes, with alias filtering so the right message is matched under load |
| **Throughput control** | `governor_batch2.py`, `ramp_controller.py`, `tls_supervisor.py` | A concurrency governor that ramps worker count against live success rate and applies backpressure — the piece that keeps success high as volume scales |
| **Identity / auth** | `pkce.py`, `careers_signup.py`, `accounts_store.py`, `config.py` | OAuth PKCE flow, signup automation, durable account store, and a single country-parameterized config (US `walmart.com` / CA) |

## Engineering highlights

- **Country-parameterized**: one framework drives both US and Canada by config (`PX_REGION`, proxy region) rather than forked codebases.
- **Adaptive concurrency**: the governor measures live success rate and ramps/throttles the worker pool instead of running a fixed count — the difference between ~90%+ success and collapse at high volume.
- **Provider-agnostic verification**: SMS and captcha both sit behind a dispatch layer, so a provider outage fails over instead of failing the run.
- **Fingerprint consistency**: a supervised `tls-client` pool keeps TLS/JA3 fingerprints stable per session to avoid trivial detection.
- **Methodical tuning**: throughput was tuned empirically (worker count, proxy region, provider mix) by measuring success-per-hour, not guessed.

## Stack

Python · asyncio · `tls-client` · IMAP · multi-provider SMS & captcha APIs · PKCE/OAuth · LiveProxies

---

*Sanitized portfolio snapshot — architecture reference only.*
