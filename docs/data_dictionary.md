# RetailPulse Data Dictionary

All data is synthetic and created for training. Dates use ISO-style strings. Monetary values are in fictional Nigerian naira (NGN) unless your team explicitly chooses another reporting currency. Blank cells represent missing values; malformed strings are intentional in selected rows.

## Reference: products.csv
| Column | Meaning | Expected type / rules |
|---|---|---|
| product_id | Unique product business key | String, e.g. P0001; required, unique |
| product_name | Display name | String; required |
| category | Product category | String; normalize to approved category values |
| unit_cost | Estimated cost per unit | Decimal >= 0 |
| list_price | Standard selling price | Decimal > 0 |
| reorder_level | Stock threshold prompting replenishment | Integer >= 0 |
| active_flag | Whether product is currently offered | Y or N |

## Reference: customers.csv
| Column | Meaning | Expected type / rules |
|---|---|---|
| customer_id | Unique customer business key | String, e.g. C00001; required, unique |
| customer_name | Synthetic display name | String; required |
| gender | Customer-provided gender category | Female, Male, Prefer not to say |
| signup_date | Customer registration date | Valid date |
| loyalty_tier | Loyalty segment | Bronze, Silver, Gold, Platinum |
| home_region | Customer home region | Approved region value |

## Reference: stores.csv
| Column | Meaning | Expected type / rules |
|---|---|---|
| store_id | Unique store business key | String, e.g. S001; required, unique |
| store_name | Store display name | String; required |
| city | City / market | String |
| region | Reporting region | Approved region value |
| opening_date | Store opening date | Valid date |
| store_status | Current operating status | Active or Inactive |

## Transactional: sales_batch_001.csv through sales_batch_004.csv
| Column | Meaning | Expected type / rules |
|---|---|---|
| transaction_id | Unique transaction-line business key | String; required and unique across all batches |
| sale_timestamp | Date/time transaction occurred | Valid ISO timestamp; not null |
| product_id | Product sold | Foreign key to products.product_id |
| customer_id | Customer making purchase | Foreign key to customers.customer_id; blank may represent guest only if business rule allows |
| store_id | Store making sale | Foreign key to stores.store_id |
| quantity | Units sold | Positive integer |
| unit_price | Actual selling price per unit | Decimal > 0 |
| discount_amount | Total discount for the transaction line | Decimal >= 0 and <= quantity * unit_price |
| payment_method | Tender type | Card, Cash, Transfer, Wallet (case-insensitive normalization may be applied) |
| source_updated_at | Source-system update timestamp | Valid timestamp; useful for incremental extraction, not necessarily same as sale date |

## Inventory: inventory_snapshots.csv
| Column | Meaning | Expected type / rules |
|---|---|---|
| snapshot_date | Date inventory was observed | Valid date |
| store_id | Store holding stock | Foreign key to stores.store_id |
| product_id | Product being counted | Foreign key to products.product_id |
| on_hand_qty | Units physically available | Integer >= 0 |
| on_order_qty | Units ordered but not yet received | Integer >= 0 |
| unit_cost | Unit valuation cost at snapshot | Decimal >= 0 |
| source_updated_at | Source update timestamp | Valid timestamp |

## Suggested derived metrics
- gross_sales = quantity * unit_price
- net_sales = gross_sales - discount_amount
- estimated_cost = quantity * product unit_cost (or snapshot/unit cost, with the chosen rule documented)
- estimated_profit = net_sales - estimated_cost

## Grain
- Sales: one row per transaction line (transaction_id).
- Inventory: one row per store-product-snapshot_date combination.
