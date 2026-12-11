-- Swap count per hour on the USDC/WETH 0.05% pool.
CREATE VIEW swaps_per_hour AS
  SELECT date_trunc('hour', to_timestamp(block_timestamp)) AS hour, count(*) AS swaps
  FROM usdc_weth_005__swap
  GROUP BY 1;
