# Model evaluation summary (held-out test sets)

## Classifiers

| model | algorithm | train_rows | test_rows | positives_in_test | threshold | roc_auc | pr_auc | precision | recall | f1 | f2 | brier | tn | fp | fn | tp |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| machine_failure | random_forest | 8000 | 2000 | 68 | 0.4067 | 0.9776 | 0.8923 | 0.9492 | 0.8235 | 0.8819 | 0.8459 | 0.00775 | 1929 | 3 | 12 | 56 |
| equipment_fault | gradient_boosting | 6137 | 1535 | 153 | 0.1394 | 0.9835 | 0.9585 | 0.8734 | 0.902 | 0.8875 | 0.8961 | 0.01443 | 1362 | 20 | 15 | 138 |

## Anomaly detector (no fault labels; stress test is synthetic)

| model | algorithm | task | train_rows | test_rows | threshold | false_alarm_rate_test | detect_shift_2_std | detect_shift_3_std | detect_shift_5_std |
|---|---|---|---|---|---|---|---|---|---|
| sensor_anomaly | isolation_forest | anomaly (no labels) | 7524 | 1881 | 0.5843 | 0.0282 | 0.0851 | 0.2021 | 0.3457 |
