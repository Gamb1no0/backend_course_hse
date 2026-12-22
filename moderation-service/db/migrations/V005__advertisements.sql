-- Keep identifiers, data and foreign keys from previous course migrations.
ALTER TABLE items RENAME TO advertisements;
ALTER INDEX items_seller_id_idx RENAME TO advertisements_seller_id_idx;
ALTER TABLE advertisements RENAME CONSTRAINT items_pkey TO advertisements_pkey;
ALTER TABLE advertisements RENAME CONSTRAINT items_seller_id_fkey TO advertisements_seller_id_fkey;
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX processed_events_age_idx ON processed_events (processed_at);
