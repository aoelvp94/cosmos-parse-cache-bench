# Dependency-wiring micro-benchmark (`wire-micro`)

Isolated Airflow-only benchmark (EmptyOperator, no dbt/Cosmos). One machine; medians over the listed rounds.

## Versions

- Python 3.12.3
- Airflow 3.3.2
- Cosmos 1.16.0 (not used by this microbench)
- platform: `Linux-6.12.120+-x86_64-with-glibc2.39`

## Results

| n tasks | mode | patched | wire s (median) | min | max | edges | hash_once ms | est 2·E·hash s | rounds |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 500 | chain | false | 0.0233 | 0.0232 | 0.0237 | 499 | 0.022 | 0.0220 | 3 |
| 500 | chain | true | 0.0031 | 0.0030 | 0.0033 | 499 | 0.022 | 0.0215 | 3 |
| 500 | fan | false | 0.0216 | 0.0213 | 0.0226 | 450 | 0.022 | 0.0201 | 3 |
| 500 | fan | true | 0.0027 | 0.0023 | 0.0029 | 450 | 0.021 | 0.0188 | 3 |
| 1000 | chain | false | 0.0786 | 0.0783 | 0.0788 | 999 | 0.038 | 0.0763 | 3 |
| 1000 | chain | true | 0.0064 | 0.0064 | 0.0067 | 999 | 0.038 | 0.0764 | 3 |
| 1000 | fan | false | 0.0653 | 0.0652 | 0.0662 | 900 | 0.033 | 0.0594 | 3 |
| 1000 | fan | true | 0.0059 | 0.0056 | 0.0061 | 900 | 0.037 | 0.0669 | 3 |
| 2500 | chain | false | 0.4011 | 0.3909 | 0.4403 | 2499 | 0.087 | 0.4360 | 3 |
| 2500 | chain | true | 0.0160 | 0.0105 | 0.0165 | 2499 | 0.074 | 0.3681 | 3 |
| 2500 | fan | false | 0.4031 | 0.3963 | 0.4130 | 2250 | 0.088 | 0.3980 | 3 |
| 2500 | fan | true | 0.0156 | 0.0150 | 0.0327 | 2250 | 0.085 | 0.3832 | 3 |
| 5000 | chain | false | 1.6176 | 1.5913 | 1.7804 | 4999 | 0.172 | 1.7150 | 3 |
| 5000 | chain | true | 0.0269 | 0.0255 | 0.0375 | 4999 | 0.148 | 1.4759 | 3 |
| 5000 | fan | false | 1.4186 | 1.4087 | 1.6603 | 4500 | 0.172 | 1.5509 | 3 |
| 5000 | fan | true | 0.0338 | 0.0337 | 0.0344 | 4500 | 0.185 | 1.6638 | 3 |
| 10000 | chain | false | 6.9534 | 6.8138 | 6.9834 | 9999 | 0.355 | 7.0951 | 3 |
| 10000 | chain | true | 0.0655 | 0.0549 | 0.0800 | 9999 | 0.356 | 7.1189 | 3 |
| 10000 | fan | false | 6.6454 | 6.2695 | 6.8415 | 9000 | 0.366 | 6.5854 | 3 |
| 10000 | fan | true | 0.0698 | 0.0614 | 0.0703 | 9000 | 0.356 | 6.4040 | 3 |

## Fingerprint equality (unpatched vs patched)

| n | mode | same task_ids_sha | same edges_sha | unpatched tasks/edges | patched tasks/edges |
|---:|---|---|---|---|---|
| 500 | chain | True | True | 500/499 | 500/499 |
| 500 | fan | True | True | 500/450 | 500/450 |
| 1000 | chain | True | True | 1000/999 | 1000/999 |
| 1000 | fan | True | True | 1000/900 | 1000/900 |
| 2500 | chain | True | True | 2500/2499 | 2500/2499 |
| 2500 | fan | True | True | 2500/2250 | 2500/2250 |
| 5000 | chain | True | True | 5000/4999 | 5000/4999 |
| 5000 | fan | True | True | 5000/4500 | 5000/4500 |
| 10000 | chain | True | True | 10000/9999 | 10000/9999 |
| 10000 | fan | True | True | 10000/9000 | 10000/9000 |

## Root cause (measured)

Each `a >> b` calls `DAGNode._set_relatives`, which builds `set[DAG]` from the endpoints' `.dag`. `DAG.__hash__` (Airflow SDK) includes `task_ids`, and `task_ids` materializes `list(self.task_dict)` — **O(N) per hash**. With E edges that is **O(E·N)**. `getattr` for the list branch also reads `task_ids` twice per hash.

Fix under test: resolve the single shared DAG by **object identity** (`is`) instead of hashing DAGs into a set. Same edges; no change to `upstream_task_ids` / `downstream_task_ids` semantics.

Generated at 2026-12-29T20:22:56.973357+00:00.
