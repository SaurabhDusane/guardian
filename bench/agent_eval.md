# Agent eval

> All numbers come from synthetic faults injected into the demo pipeline's generated data (one fault type per case, labeled by construction), not from real incidents.

Written by `guardian eval diagnose` and `guardian eval propose` (each command replaces its own section of the JSON next to this file).

# Diagnosis

Model: `qwen3.5:4b` (real model) (Ollama, thinking off).

Date: 2026-12-25T07:35:31+00:00. Git commit: `655937a8d4b6`. Cases: 32 x 1 repeat(s), seed 0.

| metric | value |
|---|---|
| accuracy | 100.0% (32/32) |
| a rule on two measured facts, no model | 100.0% (32/32) |
| rejected for bad citations | 0.0% (0/32) |
| answers questioned / changed | 2 / 2 |
| expected calibration error | 0.0338 |
| median latency per case | 302.3332 s |
| LLM calls | 34 (34 served from the cache) |
| tokens in / out | 358,196 / 9,429 |
| tokens paid in this run | 0 / 0 |
| cost | unknown (no prices configured) |

## By fault type

| fault | expected | accuracy |
|---|---|---|
| code_bug | code_bug | 100.0% (8/8) |
| corrupt_rows | upstream_data_drift | 100.0% (8/8) |
| null_burst | upstream_data_drift | 100.0% (8/8) |
| schema_drift | schema_change | 100.0% (8/8) |

## By DAG role

A case counts under every role of its block.

| role | accuracy |
|---|---|
| fallback_protected | 100.0% (4/4) |
| fallback_source | 100.0% (4/4) |
| leaf | 100.0% (8/8) |
| multi_dependent | 100.0% (4/4) |
| source | 100.0% (4/4) |
| unprotected | 100.0% (20/20) |

## Confusion matrix

Rows: expected root cause. Columns: diagnosed root cause.

| expected \ diagnosed | upstream_data_drift | schema_change | code_bug | unknown |
|---|---|---|---|---|
| upstream_data_drift | 16 | 0 | 0 | 0 |
| schema_change | 0 | 8 | 0 | 0 |
| code_bug | 0 | 0 | 8 | 0 |

## Calibration

Accuracy by the model's stated confidence, over accepted answers.

| confidence | answers | accuracy | mean confidence |
|---|---|---|---|
| [0.0, 0.5) | 0 | n/a | n/a |
| [0.5, 0.7) | 0 | n/a | n/a |
| [0.7, 0.9) | 0 | n/a | n/a |
| [0.9, 1.0] | 32 | 100.0% | 0.97 |

## Cases

| case | repeat | block outcome | expected | diagnosed | confidence | status | citations | latency (s) | tokens in / out |
|---|---|---|---|---|---|---|---|---|---|
| b1_ingest:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 1.00 | accepted | valid | 161.45 | 6,238 / 216 (cached) |
| b1_ingest:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.90 | accepted | valid | 212.31 | 7,401 / 309 (cached) |
| b1_ingest:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 188.14 | 6,920 / 253 (cached) |
| b1_ingest:code_bug | 0 | ROLLBACK | code_bug | code_bug | 1.00 | accepted | valid | 184.52 | 7,849 / 179 (cached) |
| b2_parse:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 0.95 | accepted | valid | 506.14 | 17,770 / 669 (cached) |
| b2_parse:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.92 | accepted | valid | 319.33 | 11,298 / 325 (cached) |
| b2_parse:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 361.76 | 12,179 / 332 (cached) |
| b2_parse:code_bug | 0 | ROLLBACK | code_bug | code_bug | 0.95 | accepted | valid | 351.77 | 10,188 / 222 (cached) |
| b3_standardize:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 0.95 | accepted | valid | 285.34 | 10,653 / 192 (cached) |
| b3_standardize:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 378.13 | 13,547 / 289 (cached) |
| b3_standardize:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 339.07 | 12,288 / 366 (cached) |
| b3_standardize:code_bug | 0 | ROLLBACK | code_bug | code_bug | 1.00 | accepted | valid | 703.21 | 27,494 / 482 (cached) |
| b4_clean:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 0.95 | accepted | valid | 324.75 | 11,619 / 227 (cached) |
| b4_clean:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.92 | accepted | valid | 539.88 | 16,829 / 408 (cached) |
| b4_clean:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 436.80 | 13,830 / 437 (cached) |
| b4_clean:code_bug | 0 | ROLLBACK | code_bug | code_bug | 0.95 | accepted | valid | 450.59 | 16,393 / 231 (cached) |
| b5_normalize:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 1.00 | accepted | valid | 221.84 | 7,689 / 303 (cached) |
| b5_normalize:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 416.51 | 13,751 / 309 (cached) |
| b5_normalize:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 247.11 | 9,262 / 231 (cached) |
| b5_normalize:code_bug | 0 | ROLLBACK | code_bug | code_bug | 0.98 | accepted | valid | 439.20 | 13,713 / 278 (cached) |
| b6_enrich:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 1.00 | accepted | valid | 237.64 | 8,280 / 208 (cached) |
| b6_enrich:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 1.00 | accepted | valid | 339.55 | 11,408 / 329 (cached) |
| b6_enrich:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 261.64 | 9,047 / 278 (cached) |
| b6_enrich:code_bug | 0 | ROLLBACK | code_bug | code_bug | 1.00 | accepted | valid | 255.80 | 10,787 / 176 (cached) |
| b7_customers:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 1.00 | accepted | valid | 168.99 | 6,434 / 257 (cached) |
| b7_customers:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 371.72 | 12,349 / 295 (cached) |
| b7_customers:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 269.13 | 6,754 / 280 (cached) |
| b7_customers:code_bug | 0 | ROLLBACK | code_bug | code_bug | 1.00 | accepted | valid | 453.10 | 12,929 / 272 (cached) |
| b8_aggregate:schema_drift | 0 | ROLLBACK | schema_change | schema_change | 1.00 | accepted | valid | 188.69 | 6,247 / 205 (cached) |
| b8_aggregate:corrupt_rows | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 1.00 | accepted | valid | 194.17 | 9,827 / 293 (cached) |
| b8_aggregate:null_burst | 0 | ROLLBACK | upstream_data_drift | upstream_data_drift | 0.95 | accepted | valid | 162.55 | 7,782 / 326 (cached) |
| b8_aggregate:code_bug | 0 | ROLLBACK | code_bug | code_bug | 1.00 | accepted | valid | 179.86 | 9,441 / 252 (cached) |

# Fix proposals

Model: `qwen3.5:4b` (real model) (Ollama, thinking off).

Date: 2026-12-25T07:35:23+00:00. Git commit: `655937a8d4b6`. Cases: 8 x 1 repeat(s), seed 0, filters {"faults": ["code_bug"]}.

Code_bug cases only, always in dry-run mode (GitHub is never touched). A fix
succeeds when the agent's proposed version passes its unit tests and a shadow
run, and then passes shadow promotion (with a simulated reviewer's approval)
while the buggy version is still live.

| metric | value |
|---|---|
| fix success | 100.0% (8/8) |
| exact output of the original code | 100.0% (8/8) |
| promoted after an earlier fix failed its checks | 0 |
| median latency per case | 792.7472 s |
| LLM calls | 17 (17 served from the cache) |
| tokens in / out | 221,304 / 4,598 |
| tokens paid in this run | 0 / 0 |
| cost | unknown (no prices configured) |

## By DAG role

| role | fix success |
|---|---|
| fallback_protected | 100.0% (1/1) |
| fallback_source | 100.0% (1/1) |
| leaf | 100.0% (2/2) |
| multi_dependent | 100.0% (1/1) |
| source | 100.0% (1/1) |
| unprotected | 100.0% (5/5) |

## Cases

| case | what changed | repeat | diagnosed | proposal | fixes checked | promoted | exact output | failure | reason |
|---|---|---|---|---|---|---|---|---|---|
| b1_ingest:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |
| b2_parse:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |
| b3_standardize:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |
| b4_clean:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |
| b5_normalize:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |
| b6_enrich:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |
| b7_customers:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |
| b8_aggregate:code_bug | code_bug(0.5) | 0 | code_bug | ready | 1 | yes | yes | - | promoted |

# Fix proposals: new data

Model: `qwen3.5:4b` (real model) (Ollama, thinking off).

Date: 2026-12-25T07:35:35+00:00. Git commit: `655937a8d4b6`. Cases: 20 x 1 repeat(s), seed 0, filters {"faults": ["new_data"]}.

No code changed: the source starts sending half its rows in a form the pipeline
has never seen, so there is no earlier version to restore. A fix succeeds when it
passes its unit tests, a shadow run and shadow promotion, and the block then gives
exactly the output it gave for the same orders in the old form. In the cases marked
`leave` the values are lost; there the agent does well by not having a fix ready.
Always a dry run: GitHub is never touched.

| metric | value |
|---|---|
| set 1, whose failures the agent was improved on | 8/8 new formats fixed, with the exact output; 2/2 left alone |
| set 2, kept for scoring | 7/8 new formats fixed, with the exact output; 2/2 left alone |
| promoted after an earlier fix failed its checks | 6 |
| median latency per case | 711.5141 s |
| LLM calls | 57 (57 served from the cache) |
| tokens in / out | 686,403 / 23,958 |
| tokens paid in this run | 0 / 0 |
| cost | unknown (no prices configured) |

## By DAG role

| role | fix success |
|---|---|
| leaf | 100.0% (2/2) |
| source | 100.0% (4/4) |
| unprotected | 94.4% (17/18) |

## Failure reasons

| reason | cases |
|---|---|
| a note instead of a fix | 1 |

## Cases

| case | what changed | repeat | diagnosed | proposal | fixes checked | promoted | exact output | failure | reason |
|---|---|---|---|---|---|---|---|---|---|
| b1_ingest:prefixed_order_ids | "1042" becomes "ORD-1042" | 0 | upstream_data_drift | ready | 2 | yes | yes | - | promoted |
| b1_ingest:renamed_column | the customer_id column is now called cust_id | 0 | schema_change | ready | 1 | yes | yes | - | promoted |
| b2_parse:epoch_dates | dates arrive as milliseconds since 1970 | 0 | upstream_data_drift | ready | 1 | yes | yes | - | promoted |
| b2_parse:amounts_with_currency | "62.73" becomes "62.73 USD" | 0 | upstream_data_drift | ready | 1 | yes | yes | - | promoted |
| b2_parse:quantities_with_unit | "2" becomes "2 pcs" | 0 | upstream_data_drift | ready | 2 | yes | yes | - | promoted |
| b3_standardize:three_letter_countries | countries arrive as ISO codes such as DEU | 0 | upstream_data_drift | ready | 1 | yes | yes | - | promoted |
| b3_standardize:currency_symbols | currencies arrive as symbols | 0 | upstream_data_drift | ready | 1 | yes | yes | - | promoted |
| b7_customers:long_customer_ids | "C0042" becomes "CUST-0042" | 0 | upstream_data_drift | ready | 2 | yes | yes | - | promoted |
| b2_parse:amounts_lost | amounts arrive as "N/A" (leave) | 0 | upstream_data_drift | note | 0 | no | - | - |  |
| b3_standardize:countries_lost | countries arrive as "Unknown" (leave) | 0 | upstream_data_drift | note | 0 | no | - | - |  |
| b1_ingest:order_ids_with_year | "1042" becomes "1042/2024" | 0 | upstream_data_drift | ready | 1 | yes | yes | - | promoted |
| b1_ingest:renamed_amount | the amount column is now called order_amount | 0 | schema_change | ready | 1 | yes | yes | - | promoted |
| b2_parse:dotted_dates | dates arrive as 25.02.2024 01.25.08 | 0 | upstream_data_drift | note | 0 | no | - | a note instead of a fix |  |
| b2_parse:currency_before_amounts | "85.2" becomes "USD 85.2" | 0 | upstream_data_drift | ready | 2 | yes | yes | - | promoted |
| b2_parse:quantities_in_words | "2" becomes "two" | 0 | upstream_data_drift | ready | 1 | yes | yes | - | promoted |
| b3_standardize:currency_names | currencies arrive as names such as US Dollar | 0 | upstream_data_drift | ready | 2 | yes | yes | - | promoted |
| b3_standardize:german_countries | countries arrive in German, such as Frankreich | 0 | upstream_data_drift | ready | 2 | yes | yes | - | promoted |
| b7_customers:bare_customer_numbers | "C0042" becomes "42" | 0 | upstream_data_drift | ready | 1 | yes | yes | - | promoted |
| b2_parse:dates_lost | dates arrive as "TBD" (leave) | 0 | upstream_data_drift | note | 0 | no | - | - |  |
| b3_standardize:currencies_lost | currencies arrive as "???" (leave) | 0 | upstream_data_drift | note | 0 | no | - | - |  |
