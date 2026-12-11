-- .eth registrations per day. The BaseRegistrar emits this for every controller, old or new,
-- so the count does not depend on which controller a registration went through.
CREATE VIEW registrations_per_day AS
  SELECT date_trunc('day', to_timestamp(block_timestamp)) AS day, count(*) AS registrations
  FROM base_registrar__name_registered
  GROUP BY 1;
