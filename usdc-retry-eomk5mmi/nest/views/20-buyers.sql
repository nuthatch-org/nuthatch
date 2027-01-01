-- buyers: who RECEIVED the most token in the indexed window (incoming Transfers, mints excluded).
-- "Buyer" here means recipient: routers, pools and exchange wallets show up too (run-demo labels them).
CREATE VIEW buyers AS
  SELECT "to" AS buyer,
         count(*) AS transfers_in,
         SUM(value_dec) AS received_raw,
         min(block_timestamp) AS first_ts,
         max(block_timestamp) AS last_ts
  FROM "usdc__transfer"
  WHERE "to" <> '0x0000000000000000000000000000000000000000' AND NOT value_overflow
  GROUP BY "to";
