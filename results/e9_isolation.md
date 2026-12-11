| keys | isolation | committed/s | aborted % | of which serialization % | p50 ms | p99 ms |
|---|---|---|---|---|---|---|
| 20 | SI | 276 | 40.0 | 0.0 | 33.7 | 60.2 |
| 20 | serializable | 120 | 67.8 | 46.8 | 37.9 | 70.1 |
| 100 | SI | 456 | 11.9 | 0.0 | 29.9 | 56.1 |
| 100 | serializable | 229 | 32.3 | 25.0 | 45.1 | 75.7 |
| 1000 | SI | 458 | 1.0 | 0.0 | 33.6 | 59.3 |
| 1000 | serializable | 423 | 5.0 | 3.9 | 35.2 | 56.9 |
