{{ config(materialized='table') }}

SELECT derived_table1.hcm_legacy_id__c, derived_table1.account_id
FROM (SELECT DISTINCT m.hcm_legacy_id__c,
                      m.id                                  AS account_id,
                      pg_catalog.row_number()
                      OVER (
                          PARTITION BY m.hcm_legacy_id__c
                          ORDER BY m.brand_name_formula__c) AS rn
      FROM {{ref('raw_account')}} m
      WHERE m.hcm_legacy_id__c IS NOT NULL) derived_table1
WHERE derived_table1.rn = 1