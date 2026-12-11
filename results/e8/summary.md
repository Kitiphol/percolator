| run | committed | aborted | crashed (unknown) | anomalies found | snapshot isolation | serializable |
|---|---|---|---|---|---|---|
| SI | 1946 | 1895 | 0 | G2: 75 | VALID | INVALID |
| Serializable | 1722 | 2119 | 0 | none | VALID | VALID |
| SI + crashes | 479 | 355 | 30 | G2: 15 | VALID | INVALID |
| Serializable + crashes | 340 | 357 | 25 | none | VALID | VALID |
| SI, bug: readers ignore locks | 1906 | 1935 | 0 | lost-append: 2, G2: 74, G-single: 2, snapshot-timestamp: 10 | INVALID | INVALID |
| SI + crashes, bug: no primary check | 2690 | 2020 | 242 | lost-append: 1, G2: 94 | INVALID | INVALID |
