{{ config(materialized='table') }}

SELECT derived_table1.hcm_legacy_id__c, derived_table1.id AS opportunity_id
FROM (SELECT DISTINCT m.id, m.hcm_legacy_id__c
      FROM {{ref('raw_opportunity')}} m
      WHERE m.hcm_legacy_id__c IS NOT NULL) derived_table1