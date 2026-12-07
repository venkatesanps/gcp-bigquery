-- Lab 4.7 — "Who touched the PII?" from the audit log sink (dataset dev_audit).
-- The sink writes tables named after the log, for example
--   cloudaudit_googleapis_com_data_access   (reads: who read which table and columns)
--   cloudaudit_googleapis_com_activity      (admin changes: IAM, schema, policies)
-- Logs appear a few minutes after the activity. Look at one row first:
--   SELECT * FROM dev_audit.cloudaudit_googleapis_com_data_access LIMIT 1;
-- BigQuery puts its details in protopayload_auditlog.metadataJson (a JSON string).

-- 1) Who read customer_pii in the last day, and which columns?
SELECT
  timestamp,
  protopayload_auditlog.authenticationInfo.principalEmail                            AS principal,
  JSON_VALUE(protopayload_auditlog.metadataJson, '$.tableDataRead.reason')           AS reason,
  JSON_VALUE_ARRAY(protopayload_auditlog.metadataJson, '$.tableDataRead.fields')     AS columns_read,
  JSON_VALUE(protopayload_auditlog.metadataJson, '$.tableDataRead.jobName')          AS job
FROM dev_audit.cloudaudit_googleapis_com_data_access
WHERE timestamp > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  AND protopayload_auditlog.resourceName LIKE '%/tables/customer_pii'
  AND JSON_QUERY(protopayload_auditlog.metadataJson, '$.tableDataRead') IS NOT NULL
ORDER BY timestamp DESC;

-- 2) Who read the SSN column specifically?
SELECT DISTINCT
  protopayload_auditlog.authenticationInfo.principalEmail AS principal
FROM dev_audit.cloudaudit_googleapis_com_data_access,
     UNNEST(JSON_VALUE_ARRAY(protopayload_auditlog.metadataJson, '$.tableDataRead.fields')) AS col
WHERE timestamp > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND protopayload_auditlog.resourceName LIKE '%/tables/customer_pii'
  AND col = 'ssn';

-- 3) Admin changes on datasets and tables (schema, IAM, row access policies).
SELECT
  timestamp,
  protopayload_auditlog.authenticationInfo.principalEmail AS principal,
  protopayload_auditlog.methodName                         AS method,
  protopayload_auditlog.resourceName                       AS resource
FROM dev_audit.cloudaudit_googleapis_com_activity
WHERE timestamp > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
ORDER BY timestamp DESC
LIMIT 50;
