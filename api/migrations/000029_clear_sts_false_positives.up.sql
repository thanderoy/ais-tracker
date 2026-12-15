-- Clear ship-to-ship events recorded under the old detection rules. Those
-- rules had no vessel-type, size or harbour-distance filter, so the first runs
-- after ports were seeded flagged thousands of moored barges and harbour craft.
-- The table only ever held rows from those runs; the scan repopulates it from
-- the last hour of positions under the new rules.
DELETE FROM sts_events;
