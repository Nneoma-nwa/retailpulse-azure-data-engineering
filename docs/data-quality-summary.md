# Data-quality summary

The supplied notebook output records the following full-run reconciliation:

- Sales input: 50,000 rows; 49,969 retained in Silver; 30 quarantined; 1 superseded duplicate.
- Inventory input: 9,900 rows; 9,892 retained in Silver; 8 quarantined.
- Reference data: 5,000 customers, 500 products and 15 stores.
- Final Silver validation reported `ALL FINAL VALIDATION CHECKS PASSED`.
- Gold read-back verification reported 5,000 customers, 500 products, 15 stores, 49,969 sales and 9,892 inventory rows.

Quarantined and superseded records are accounted for rather than silently discarded. These figures describe the supplied run outputs.
