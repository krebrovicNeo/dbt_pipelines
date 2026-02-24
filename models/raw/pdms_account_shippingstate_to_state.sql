{{ config(materialized='ephemeral') }}

SELECT DISTINCT 'PDMS'::character varying AS business_division,
                a.shippingstate           AS raw_state_value,
                CASE
                    WHEN a.shippingstate::text ~~* 'al'::character varying::text THEN 'AL'::character varying
                    WHEN a.shippingstate::text ~~* 'ak'::character varying::text THEN 'AK'::character varying
                    WHEN a.shippingstate::text ~~* 'az'::character varying::text THEN 'AZ'::character varying
                    WHEN a.shippingstate::text ~~* 'ar'::character varying::text THEN 'AR'::character varying
                    WHEN a.shippingstate::text ~~* 'CA'::character varying::text THEN 'CA'::character varying
                    WHEN a.shippingstate::text ~~* 'co'::character varying::text THEN 'CO'::character varying
                    WHEN a.shippingstate::text ~~* 'ct'::character varying::text THEN 'CT'::character varying
                    WHEN a.shippingstate::text ~~* 'de'::character varying::text THEN 'DE'::character varying
                    WHEN a.shippingstate::text ~~* 'dc'::character varying::text THEN 'DC'::character varying
                    WHEN a.shippingstate::text ~~* 'fl'::character varying::text THEN 'FL'::character varying
                    WHEN a.shippingstate::text ~~* 'GA'::character varying::text THEN 'GA'::character varying
                    WHEN a.shippingstate::text ~~* 'gu'::character varying::text THEN 'GU'::character varying
                    WHEN a.shippingstate::text ~~* 'hi'::character varying::text THEN 'HI'::character varying
                    WHEN a.shippingstate::text ~~* 'id'::character varying::text THEN 'ID'::character varying
                    WHEN a.shippingstate::text ~~* 'il'::character varying::text THEN 'IL'::character varying
                    WHEN a.shippingstate::text ~~* 'in'::character varying::text THEN 'IN'::character varying
                    WHEN a.shippingstate::text ~~* 'ia'::character varying::text THEN 'IA'::character varying
                    WHEN a.shippingstate::text ~~* 'ks'::character varying::text THEN 'KS'::character varying
                    WHEN a.shippingstate::text ~~* 'ky'::character varying::text THEN 'KY'::character varying
                    WHEN a.shippingstate::text ~~* 'la'::character varying::text THEN 'LA'::character varying
                    WHEN a.shippingstate::text ~~* 'me'::character varying::text THEN 'ME'::character varying
                    WHEN a.shippingstate::text ~~* 'md'::character varying::text THEN 'MD'::character varying
                    WHEN a.shippingstate::text ~~* 'ma'::character varying::text THEN 'MA'::character varying
                    WHEN a.shippingstate::text ~~* 'mi'::character varying::text THEN 'MI'::character varying
                    WHEN a.shippingstate::text ~~* 'mn'::character varying::text THEN 'MN'::character varying
                    WHEN a.shippingstate::text ~~* 'ms'::character varying::text THEN 'MS'::character varying
                    WHEN a.shippingstate::text ~~* 'mo'::character varying::text THEN 'MO'::character varying
                    WHEN a.shippingstate::text ~~* 'mt'::character varying::text THEN 'MT'::character varying
                    WHEN a.shippingstate::text ~~* 'ne'::character varying::text THEN 'NE'::character varying
                    WHEN a.shippingstate::text ~~* 'nv'::character varying::text THEN 'NV'::character varying
                    WHEN a.shippingstate::text ~~* 'nh'::character varying::text THEN 'NH'::character varying
                    WHEN a.shippingstate::text ~~* 'nj'::character varying::text THEN 'NJ'::character varying
                    WHEN a.shippingstate::text ~~* 'nm'::character varying::text THEN 'NM'::character varying
                    WHEN a.shippingstate::text ~~* 'ny'::character varying::text THEN 'NY'::character varying
                    WHEN a.shippingstate::text ~~* 'nc'::character varying::text THEN 'NC'::character varying
                    WHEN a.shippingstate::text ~~* 'nd'::character varying::text THEN 'ND'::character varying
                    WHEN a.shippingstate::text ~~* 'oh'::character varying::text THEN 'OH'::character varying
                    WHEN a.shippingstate::text ~~* 'ok'::character varying::text THEN 'OK'::character varying
                    WHEN a.shippingstate::text ~~* 'or'::character varying::text THEN 'OR'::character varying
                    WHEN a.shippingstate::text ~~* 'pa'::character varying::text THEN 'PA'::character varying
                    WHEN a.shippingstate::text ~~* 'pr'::character varying::text THEN 'PR'::character varying
                    WHEN a.shippingstate::text ~~* 'ri'::character varying::text THEN 'RI'::character varying
                    WHEN a.shippingstate::text ~~* 'sc'::character varying::text THEN 'SC'::character varying
                    WHEN a.shippingstate::text ~~* 'sd'::character varying::text THEN 'SD'::character varying
                    WHEN a.shippingstate::text ~~* 'tn'::character varying::text THEN 'TN'::character varying
                    WHEN a.shippingstate::text ~~* 'tx'::character varying::text THEN 'TX'::character varying
                    WHEN a.shippingstate::text ~~* 'ut'::character varying::text THEN 'UT'::character varying
                    WHEN a.shippingstate::text ~~* 'vt'::character varying::text THEN 'VT'::character varying
                    WHEN a.shippingstate::text ~~* 'vi'::character varying::text THEN 'VI'::character varying
                    WHEN a.shippingstate::text ~~* 'va'::character varying::text THEN 'VA'::character varying
                    WHEN a.shippingstate::text ~~* 'wa'::character varying::text THEN 'WA'::character varying
                    WHEN a.shippingstate::text ~~* 'wv'::character varying::text THEN 'WV'::character varying
                    WHEN a.shippingstate::text ~~* 'wi'::character varying::text THEN 'WI'::character varying
                    WHEN a.shippingstate::text ~~* 'wy'::character varying::text THEN 'WY'::character varying
                    WHEN a.shippingstate::text ~~* 'ab'::character varying::text THEN 'AB'::character varying
                    WHEN a.shippingstate::text ~~* 'bc'::character varying::text THEN 'BC'::character varying
                    WHEN a.shippingstate::text ~~* 'mb'::character varying::text THEN 'MB'::character varying
                    WHEN a.shippingstate::text ~~* 'nb'::character varying::text THEN 'NB'::character varying
                    WHEN a.shippingstate::text ~~* 'nl'::character varying::text THEN 'NL'::character varying
                    WHEN a.shippingstate::text ~~* 'ns'::character varying::text THEN 'NS'::character varying
                    WHEN a.shippingstate::text ~~* 'nu'::character varying::text THEN 'NU'::character varying
                    WHEN a.shippingstate::text ~~* 'on'::character varying::text THEN 'ON'::character varying
                    WHEN a.shippingstate::text ~~* 'pe'::character varying::text THEN 'PE'::character varying
                    WHEN a.shippingstate::text ~~* 'qc'::character varying::text THEN 'QC'::character varying
                    WHEN a.shippingstate::text ~~* 'sk'::character varying::text THEN 'SK'::character varying
                    WHEN a.shippingstate::text ~~* 'yt'::character varying::text THEN 'YT'::character varying

                    WHEN a.shippingstate::text ~~* 'as'::character varying::text THEN 'AS'::character varying
                    WHEN a.shippingstate::text ~~* 'fm'::character varying::text THEN 'FM'::character varying
                    WHEN a.shippingstate::text ~~* 'mh'::character varying::text THEN 'MH'::character varying
                    WHEN a.shippingstate::text ~~* 'mp'::character varying::text THEN 'MP'::character varying
                    WHEN a.shippingstate::text ~~* 'pu'::character varying::text THEN 'PU'::character varying
                    WHEN a.shippingstate::text ~~* 'pw'::character varying::text THEN 'PW'::character varying
                    WHEN a.shippingstate::text ~~* 'pr'::character varying::text THEN 'PR'::character varying
                    WHEN a.shippingstate::text ~~* 'um'::character varying::text THEN 'UM'::character varying

                    WHEN a.shippingstate::text ~~* 'florida%'::character varying::text THEN 'FL'::character varying
                    WHEN a.shippingstate::text ~~* 'alaska%'::character varying::text THEN 'AK'::character varying
                    WHEN a.shippingstate::text ~~* 'district of columbia%'::character varying::text
                        THEN 'DC'::character varying
                    WHEN a.shippingstate::text ~~* 'pennsylvania%'::character varying::text THEN 'PA'::character varying
                    WHEN a.shippingstate::text ~~* 'vermont%'::character varying::text THEN 'VT'::character varying
                    WHEN a.shippingstate::text ~~* 'new hampshire%'::character varying::text
                        THEN 'NH'::character varying
                    WHEN a.shippingstate::text ~~* 'arizona%'::character varying::text THEN 'AZ'::character varying
                    WHEN a.shippingstate::text ~~* 'massachusetts%'::character varying::text
                        THEN 'MA'::character varying
                    WHEN a.shippingstate::text ~~* 'new york%'::character varying::text THEN 'NY'::character varying
                    WHEN a.shippingstate::text ~~* 'colorado%'::character varying::text THEN 'CO'::character varying
                    WHEN a.shippingstate::text ~~* 'alabama%'::character varying::text THEN 'AL'::character varying
                    WHEN a.shippingstate::text ~~* 'texas%'::character varying::text THEN 'TX'::character varying
                    WHEN a.shippingstate::text ~~* 'washington%'::character varying::text THEN 'WA'::character varying
                    WHEN a.shippingstate::text ~~* 'georgia%'::character varying::text THEN 'GA'::character varying
                    WHEN a.shippingstate::text ~~* 'rhode island%'::character varying::text THEN 'RI'::character varying
                    WHEN a.shippingstate::text ~~* 'oregon%'::character varying::text THEN 'OR'::character varying
                    WHEN a.shippingstate::text ~~* 'michigan%'::character varying::text THEN 'MI'::character varying
                    WHEN a.shippingstate::text ~~* 'ohio%'::character varying::text THEN 'OH'::character varying
                    WHEN a.shippingstate::text ~~* 'new mexico%'::character varying::text THEN 'NM'::character varying
                    WHEN a.shippingstate::text ~~* 'new jersey%'::character varying::text THEN 'NY'::character varying
                    WHEN a.shippingstate::text ~~* 'tennessee%'::character varying::text THEN 'TN'::character varying
                    WHEN a.shippingstate::text ~~* 'north carolina%'::character varying::text
                        THEN 'NC'::character varying
                    WHEN a.shippingstate::text ~~* 'virginia%'::character varying::text THEN 'VA'::character varying
                    WHEN a.shippingstate::text ~~* 'california'::character varying::text THEN 'CA'::character varying
                    WHEN a.shippingstate::text ~~* 'oklahoma%'::character varying::text THEN 'OK'::character varying
                    WHEN a.shippingstate::text ~~* 'd.c.'::character varying::text THEN 'DC'::character varying
                    WHEN a.shippingstate::text ~~* 'guam'::character varying::text THEN 'GU'::character varying
                    WHEN a.shippingstate::text ~~* 'usvi'::character varying::text THEN 'VI'::character varying
                    WHEN a.shippingstate::text ~~* 'american samoa'::character varying::text
                        THEN 'AS'::character varying
                    WHEN a.shippingstate::text ~~* 'federated states of micronesia'::character varying::text
                        THEN 'FM'::character varying
                    WHEN a.shippingstate::text ~~* 'marshall islands'::character varying::text
                        THEN 'MH'::character varying
                    WHEN a.shippingstate::text ~~* 'commonwealth of the northern mariana islands'::character varying::text
                        THEN 'MP'::character varying
                    WHEN a.shippingstate::text ~~* 'palau'::character varying::text THEN 'PW'::character varying
                    WHEN a.shippingstate::text ~~* 'puerto rico'::character varying::text THEN 'PR'::character varying
                    WHEN a.shippingstate::text ~~* 'u.s. minor outlying islands'::character varying::text
                        THEN 'UM'::character varying
                    WHEN a.shippingstate::text ~~* 'u.s. virgin islands%'::character varying::text
                        THEN 'VI'::character varying
                    WHEN a.shippingstate::text ~~* 'alberta'::character varying::text THEN 'AB'::character varying
                    WHEN a.shippingstate::text ~~* 'british columbia'::character varying::text
                        THEN 'BC'::character varying
                    WHEN a.shippingstate::text ~~* 'manitoba'::character varying::text THEN 'MB'::character varying
                    WHEN a.shippingstate::text ~~* 'new brunswick'::character varying::text THEN 'NB'::character varying
                    WHEN a.shippingstate::text ~~* 'newfoundland and labrador'::character varying::text
                        THEN 'NL'::character varying
                    WHEN a.shippingstate::text ~~* 'northwest territories'::character varying::text
                        THEN 'NT'::character varying
                    WHEN a.shippingstate::text ~~* 'nova scotia'::character varying::text THEN 'NS'::character varying
                    WHEN a.shippingstate::text ~~* 'nunavut'::character varying::text THEN 'NU'::character varying
                    WHEN a.shippingstate::text ~~* 'ontario'::character varying::text THEN 'ON'::character varying
                    WHEN a.shippingstate::text ~~* 'prince edward island'::character varying::text
                        THEN 'PE'::character varying
                    WHEN a.shippingstate::text ~~* 'quebec'::character varying::text THEN 'QC'::character varying
                    WHEN a.shippingstate::text ~~* 'saskatchewan'::character varying::text THEN 'SK'::character varying
                    WHEN a.shippingstate::text ~~* 'yucatan'::character varying::text THEN 'YT'::character varying
                    WHEN a.shippingstate::text ~~* 'TA'::character varying::text THEN 'unmapped'::character varying
                    WHEN a.shippingstate::text ~~* 'TB'::character varying::text THEN 'unmapped'::character varying
                    WHEN a.shippingstate::text ~~* 'TL'::character varying::text THEN 'unmapped'::character varying
                    WHEN a.shippingstate::text ~~* 'UK'::character varying::text THEN 'unmapped'::character varying
                    ELSE 'unmapped'::character varying
                    END                   AS mapped_state_value
FROM {{ref('raw_account')}} a
ORDER BY a.shippingstate