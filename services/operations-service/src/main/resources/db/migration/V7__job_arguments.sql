-- Exact bounded arguments carried by a job. The signed grant binds their
-- canonical hash; the column is nullable for rows created before V7.
ALTER TABLE operation_jobs
  ADD COLUMN arguments_json JSON NULL AFTER parameter_hash;
