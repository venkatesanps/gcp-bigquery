-- Lab 4.1 — Load 200,000 synthetic customers into the tagged table Terraform created.
-- All values are fake: SSNs start with 9 (never issued as SSNs), emails use example.com.

INSERT INTO dev_curated.customer_pii
  (customer_id, card_id, full_name, state, credit_limit, ssn, email, phone)
SELECT
  FORMAT('CU%07d', n)                                                     AS customer_id,
  FORMAT('C%07d', n)                                                      AS card_id,
  CONCAT(['Asha', 'Ben', 'Carla', 'Dev', 'Elena', 'Farid', 'Grace', 'Hiro'][OFFSET(MOD(n, 8))],
         ' ',
         ['Rao', 'Smith', 'Lopez', 'Kim', 'Okafor', 'Novak', 'Iyer', 'Brown'][OFFSET(MOD(DIV(n, 8), 8))]) AS full_name,
  ['TX', 'NC', 'CA', 'NY', 'FL', 'AZ', 'IL', 'GA'][OFFSET(MOD(DIV(n, 64), 8))] AS state,
  CAST(1000 * (1 + MOD(n, 20)) AS NUMERIC)                                AS credit_limit,
  FORMAT('9%02d-%02d-%04d', MOD(n, 100), MOD(DIV(n, 100), 100), MOD(n, 10000)) AS ssn,
  FORMAT('customer%07d@example.com', n)                                   AS email,
  FORMAT('555-%03d-%04d', MOD(n, 1000), MOD(DIV(n, 7), 10000))            AS phone
FROM UNNEST(GENERATE_ARRAY(0, 199999)) AS n;

-- You hold Fine-Grained Reader on both tags (Terraform's my_email), so you see clear text.
SELECT customer_id, state, ssn, email, phone
FROM dev_curated.customer_pii
LIMIT 5;
