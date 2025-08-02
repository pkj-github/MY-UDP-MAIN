WITH CTE_AT_D_HCP AS(

SELECT
 account_id
,source_account_aid
,rx_account_veeva_id
,name
,salutation
,record_type
,country_code
,gender
,account_is_person_ind
,medical_education_number
,person_title
,person_email
,primary_parent_account
,specialty_1
,specialty_2
,rx_hcp_account_type
,rx_status
,customer_master_status
,rx_gigya_id
,core_gsk_se_id
,orgunit
,core_gsk_mdm_id
,deleted_ind
,rx_eu5_gsk_nano_brick
,language_cd
,marketname
,region
,speaker_ind --/*Request from ATLAS team*/
,rx_ee_ind --/*Request from ATLAS team*/

FROM  D_ACCOUNT

WHERE
deleted_ind=0
--/*AND RX_STATUS = 'Active' AND ACCOUNT_IS_PERSON_IND=1*/
AND record_type in ('Professional_vod','NA Professional')
)

SELECT * FROM CTE_AT_D_HCP