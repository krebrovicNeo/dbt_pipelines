{{ config(materialized='table') }}

WITH history as
         (select case when h.business_division = 'PDMS' then 'Power' else h.business_division end,
                 isnull(am.account_id, h.account_id)                 as account_id,
                 account_name,
                 state,
                 null                                                as city,      -- this did not exist in pre merge dataset
                 null                                                as employees, -- this did not exist in pre merge dataset
                 postal_code,
                 total_fte,
                 territory,
                 industry,
                 account_became_customer_date,
                 h.business_division                                 as account_brand,
                 isnull(m.item_code, h.item_code)                    as item_code,
                 isnull(m.name, h.item_name)                         as item_name,
                 isnull(m.family, h.product_family)                  as product_family,
                 is_core_product,
                 case
                     when isnull(m.product_code, h.product_code) = 'PowerTraining' then 'PowerPolicy'
                     else isnull(m.product_code, h.product_code) end as product_code,
                 income_account,
                 first_subscription_start_date,
                 subscription_start_date::date,
                 subscription_end_date::date,
                 subscription_end_of_month_date,
                 subscription_arr,
                 transaction_amount,
                 is_cancelled,
                 subscription_status,
                 contract_end_date
          from sfdc_silver.mv_account_product_subscriptions_hist h
                   left outer join (select distinct item_code,
                                                    name,
                                                    family,
                                                    product_code,
                                                    business_division,
                                                    is_core_product
                                    from {{ref('raw_new_product2_mapping')}}) m
                                   on m.name = h.item_name
                   left join {{ref('stg_account_mapping')}} am
                             on am.hcm_legacy_id__c = h.account_id
          where subscription_end_date < '2023-01-01'
            and h.business_division = 'HCM'
             -- and  isnull(am.account_id, h.account_id) = '001A000000iQAOYIA4'
             -- and isnull(m.product_code, h.product_code) = 'IN'
             -- and m.name = 'Biddle Software'
             -- and h.account_id = ''
         ),
     history_hcm_subs_start_Date as
         (select isnull(am.account_id, h.account_id)                 as account_id,
                 --h.account_name,
                 --isnull(m.item_code, h.item_code)                    as                            item_code,
                 --isnull(m.name, h.item_name)                         as                            item_name,
                 -- isnull(m.family, h.product_family)                  as                            product_family,
                 case
                     when isnull(m.product_code, h.product_code) = 'PowerTraining'
                         then 'PowerPolicy'
                     else isnull(m.product_code, h.product_code) end as product_code,
                 min(subscription_start_date)::date                  as subscription_start_date

          from sfdc_silver.mv_account_product_subscriptions_hist h
                   left outer join (select distinct item_code, name, family, product_code, business_division
                                    from {{ref('raw_new_product2_mapping')}}) m
                                   on m.item_code = h.product_code
                   left join {{ref('stg_account_mapping')}} am
                             on am.hcm_legacy_id__c = h.account_id
          where 1 = 1
            and subscription_end_date >= '2023-01-01'
            and subscription_start_date <= '2023-01-01'
            -- and  isnull(am.account_id, h.account_id) = '001Uh00000ENwZlIAL'
            -- and subscription_start_date <
            and h.business_division = 'HCM'
          --and isnull(m.product_code, h.product_code) = 'ON'
          group by 1, 2)
        ,
     first_positive_transaction as
         (SELECT s2.sbqq__startdate__c::date
               , s2.sbqq__account__c
               , case
                     when m.product_code = 'PowerTraining' then 'PowerPolicy'
                     else m.product_code end as                                                         product_code
               , ROW_NUMBER()
                 OVER (PARTITION BY s2.sbqq__account__c, m.product_code ORDER BY s2.sbqq__startdate__c) n
          FROM {{ref('raw_sbqq_subscription__c')}} s2
                   INNER JOIN {{ref('raw_product2')}} p2
                              ON s2.sbqq__product__c = p2.id
                   left join (select distinct item_code, name, family, product_code, business_division
                              from {{ref('raw_new_product2_mapping')}}) m
                             on m.item_code = p2.productcode
          WHERE s2.isdeleted = 0),
     post_cutoff as (SELECT m.business_division                                             as business_division
                          , a.id                                                            as account_id
                          , a.name                                                          as account_name
                          , a.date_became_customer__c                                       as account_became_customer_date
                          , a.brand_name_formula__c                                         as account_brand
                          , pass.mapped_state_value                                         as state
                          , a.shippingcity                                                  as city
                          , a.shippingpostalcode                                            as postal_code
                          , a.total_fte__c                                                  as employees
                          , a.industry                                                      as industry
                          , m.family                                                        as product_family
                          , m.item_code                                                     as item_code
                          , m.name                                                          as item_name
                          , m.is_core_product
                          , case
                                when m.product_code = 'PowerTraining' then 'PowerPolicy'
                                else m.product_code end                                     as product_code

                          , CASE
                                WHEN s.sbqq__terminateddate__c is not null AND current_date > s.end_date__c
                                    THEN 'Terminated'
                                WHEN current_date < s.sbqq__startdate__c THEN 'Draft'
                                WHEN current_date > s.end_date__c THEN 'Expired'
                                ELSE 'Active' END                                           as subscription_status

                          , s.sbqq__startdate__c::date                                      as subscription_start_date -- the earliest startdate of subscription (multiyear deal)
                          , s.end_date__c::date                                             as subscription_end_date
                          , last_day(s.end_date__c)                                         as subscription_end_of_month_date


                          , SUM(s.final_year_arr__c)                                        as subscription_arr
                          , SUM(s.arr_contracted__c)                                        as subscription_arr_contracted
                          , SUM(s.line_arr__c)                                              as subscription_arr_line
                          , c.enddate                                                       as contract_end_date       -- New field from contract object
                          , SRSaaSOpticsMigration__c
                          , a.hcm_legacy_id__c                                              as account_legacy_id
                          , s.id                                                            as subscription_id
                          , count(*) over (partition by a.id,item_code,s.end_date__c::date) as subscription_count


                     FROM {{ref('raw_sbqq_subscription__c')}} s
                              INNER JOIN {{ref('raw_account')}} a
                                         ON s.sbqq__account__c = a.id

                              LEFT OUTER JOIN {{ref('raw_product2')}} p
                                              ON s.sbqq__product__c = p.id

                              left outer join (select distinct item_code,
                                                               name,
                                                               family,
                                                               product_code,
                                                               business_division,
                                                               is_core_product
                                               from {{ref('raw_new_product2_mapping')}}) m
                                              on m.item_code = p.productcode


                              LEFT OUTER JOIN {{ref('pdms_account_shippingstate_to_state')}} pass
                                              ON pass.raw_state_value = a.shippingstate

                              LEFT OUTER JOIN mappings.v_pdms_subscription_productfamily_to_productgroup map -- this needs to be refatored entirely
                                              ON map.raw_productfamily_value = p.family

                              LEFT OUTER JOIN {{ref('raw_contract')}} c -- new join
                                              ON s.sbqq__contract__c = c.id


                     WHERE s.isdeleted = 0
                       AND a.isdeleted = 0
                       AND p.product_type__c = 'Recurring' -- review values
                     /* The only values listed are "Recurring", "Services", and null. This appears accurate */
                     --  and account_id = '001Uh00000ENwZlIAL'
                     -- and product_code = 'ON'
                     -- and s.id    = 'a7bUh0000003efFIAQ'

                     GROUP BY a.id, s.id,
                              a.name, m.is_core_product,
                              a.date_became_customer__c,
                              pass.mapped_state_value,
                              a.shippingpostalcode,
                              a.total_fte__c,
                              a.industry,
                              a.shippingcity,
                              m.business_division,
                              map.mapped_productfamily_value,
                              p.family,
                              p.productcode,
                              p.name,
                              s.sbqq__startdate__c,
                              s.end_date__c,
                              s.sbqq__terminateddate__c,
                              last_day(s.sbqq__enddate__c),
                              s.sbqq__subscriptionenddate__c,
                              c.enddate, SRSaaSOpticsMigration__c,
                              brand_name_formula__c,
                              a.hcm_legacy_id__c
                             , m.family
                             , m.item_code
                             , m.name
                             , m.product_code)
-- bring first_subscription_start_date from history
select distinct combined.business_division,
                combined.account_id,
                combined.account_name,
                combined.state,
                combined.city,
                combined.employees,
                combined.postal_code,
                combined.total_fte,
                combined.territory,
                combined.industry,
                combined.account_became_customer_date,
                combined.account_brand,
                combined.item_code,
                combined.item_name,
                combined.product_family,
                combined.product_code,
                is_core_product,
                combined.income_account,
                first_positive_transaction_combined.first_subscription_start_date,
                isnull(subs_hcm_hist.subscription_start_date,
                       combined.subscription_start_date) as subscription_start_date,
                combined.subscription_end_date,
                combined.subscription_end_of_month_date,
                combined.subscription_arr,
                combined.transaction_amount,
                combined.is_cancelled,
                combined.subscription_status,
                combined.contract_end_date,
                combined.subscription_id,
                subscription_count

from (select business_division,
             account_id,
             account_name,
             state,
             city,
             employees,
             postal_code,
             total_fte,
             territory,
             industry,
             account_became_customer_date,
             account_brand,
             item_code,
             item_name,
             product_family,
             product_code,
             is_core_product,
             income_account,
             first_subscription_start_date,
             subscription_start_date::date,
             subscription_end_date::date,
             subscription_end_of_month_date,
             subscription_arr,
             transaction_amount,
             is_cancelled,
             subscription_status,
             contract_end_date,
             null::varchar as account_legacy_id,
             null          as subscription_id,
             null          as subscription_count
      from history
      where subscription_end_date < '2023-01-01'
      union all
      select business_division
           , account_id
           , account_name
           , state
           , city
           , employees
           , postal_code
           , employees
           , industry as territory --redundant, for now
           , industry
           , account_became_customer_date
           , account_brand
           , item_code
           , item_name
           , product_family
           , product_code
           , is_core_product
           , NULL     as income_account
           , null     as first_subscription_start_date
           , subscription_start_date
           , subscription_end_date
           , subscription_end_of_month_date
           , subscription_arr
           , NULL        astransaction_amount
           , NULL     as is_cancelled
           , subscription_status
           , contract_end_date
           , account_legacy_id
           , subscription_id
           , subscription_count
      from post_cutoff
      where                                --subscription_end_date >= '2024-10-01'
          SRSaaSOpticsMigration__c = false -- power records
         or (SRSaaSOpticsMigration__c = true and subscription_end_date >= '2023-01-01') -- hcm records only if they are opened at the time of the merge
     ) combined
         left join (select account_id, product_code, first_subscription_start_date
                    from (select account_id,
                                 product_code,
                                 first_subscription_start_date,
                                 row_number()
                                 over (partition by account_id, product_code order by first_subscription_start_date) as index
                          from (select account_id, product_code, first_subscription_start_date
                                from history
                                union all
                                select t.sbqq__account__c, t.product_code, t.sbqq__startdate__c
                                from first_positive_transaction t
                                where t.n = 1) a) ab
                    where index = 1 -- making sure that we return only one record per acc and product
                    ) first_positive_transaction_combined
                   on first_positive_transaction_combined.account_id = combined.account_id
                       and first_positive_transaction_combined.product_code = combined.product_code
         left join (select account_id,
                           product_code,
                           subscription_start_date
                    from history_hcm_subs_start_Date) subs_hcm_hist
                   on subs_hcm_hist.account_id = combined.account_id
                       and subs_hcm_hist.product_code = combined.product_code
                       and combined.subscription_end_date >= '2023-01-01' and
                      combined.subscription_start_date <= '2023-01-01'