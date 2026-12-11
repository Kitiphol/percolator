| crash point | crashes | all keys committed | all keys rolled back | partial (atomicity bug) | unexpected outcome |
|---|---|---|---|---|---|
| after-all-prewrites | 10 | 0 | 10 | 0 | 0 |
| after-commit-ts | 16 | 0 | 16 | 0 | 0 |
| after-primary-commit | 15 | 15 | 0 | 0 | 0 |
| after-primary-prewrite | 18 | 0 | 18 | 0 | 0 |
| mid-secondaries | 16 | 16 | 0 | 0 | 0 |
