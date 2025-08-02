SELECT
  cast(dc.country_id as string) as country_id,
  cl_country_name,
  aa_country_name,
  country_alpha3_code,
  country_alpha2_code,
  crm_country_name,
  cl_source_country_aid,
  country_alpha3_code as marketname,
  ca.region
FROM
  D_COUNTRY DC
INNER JOIN {Q_FLTR_DB}.D_COUNTRY_VEEVA CA
  ON DC.country_alpha3_code = CA.marketname
WHERE CA.region = '{Q_FLTR_REGION}'
AND country_alpha3_code = '{Q_FLTR_MARKET}'