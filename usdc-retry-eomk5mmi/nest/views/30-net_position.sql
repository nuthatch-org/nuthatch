-- net_position: received minus sent inside the indexed window. This is NOT a balance unless the
-- window starts at the contract's deployment. Use it for "who accumulated most this month".
CREATE VIEW net_position AS
  WITH i AS (SELECT "to" AS addr, SUM(value_dec) AS v FROM "usdc__transfer" WHERE NOT value_overflow GROUP BY "to"),
       o AS (SELECT "from" AS addr, SUM(value_dec) AS v FROM "usdc__transfer" WHERE NOT value_overflow GROUP BY "from")
  SELECT COALESCE(i.addr, o.addr) AS addr,
         COALESCE(i.v, 0) - COALESCE(o.v, 0) AS net_raw
  FROM i FULL OUTER JOIN o ON i.addr = o.addr
  WHERE COALESCE(i.addr, o.addr) <> '0x0000000000000000000000000000000000000000';
