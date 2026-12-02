# Setup progress — see project doc claude/README_platform_setup.md for the full log

Resume point (2 Dec 2026): notebook 00_uc_setup, Cell 2 — create schemas
bronze, silver, gold, rt_bronze, rt_silver, rt_gold, rt_audit in catalog finacle_platform.
Then: Step 0.9 Event Hubs (evhns-finacle-platform), 0.10 Key Vault (kv-finacle-platform) + scope finacle-rt,
0.11 website .env + smoke test.

Created so far: rg-finacle-platform, finacledataadls (+5 containers, IAM), dbw-finacle-platform
(Premium, Hybrid, No Public IP = No), ac-finacle-platform, sc_finacle_platform, el_fp_raw/_bronze/_silver/_gold/_audit,
catalog finacle_platform (managed location finacle-audit/uc_managed/finacle_platform),
cluster cl-finacle-dev (Standard_D4ds_v5, single node, 15-min auto-terminate).
