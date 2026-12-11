| crash point | crashes | all keys committed | all keys rolled back | partial (atomicity bug) | unexpected outcome |
|---|---|---|---|---|---|
| after-all-prewrites | 11 | 0 | 11 | 0 | 0 |
| after-commit-ts | 13 | 0 | 13 | 0 | 0 |
| after-primary-commit | 11 | 11 | 0 | 0 | 0 |
| after-primary-prewrite | 18 | 0 | 18 | 0 | 0 |
| mid-secondaries | 11 | 11 | 0 | 0 | 0 |
