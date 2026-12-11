-- Biggest senders by USDC moved since the nest's start block. USDC has 6 decimals.
CREATE VIEW top_senders AS
  SELECT "from" AS sender, count(*) AS transfers, sum("value_dec") / 1e6 AS usdc_sent
  FROM usdc__transfer
  GROUP BY "from";
