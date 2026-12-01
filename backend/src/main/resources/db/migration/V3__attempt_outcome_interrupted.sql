-- An attempt whose consumer died before finishing is recorded as INTERRUPTED
-- rather than a processing FAILURE: the work never failed, it stopped. The old
-- check constraint only allowed IN_FLIGHT/SUCCESS/FAILURE.
ALTER TABLE processing_attempt DROP CONSTRAINT chk_attempt_outcome;
ALTER TABLE processing_attempt ADD CONSTRAINT chk_attempt_outcome
    CHECK (outcome IN ('IN_FLIGHT', 'SUCCESS', 'FAILURE', 'INTERRUPTED'));
