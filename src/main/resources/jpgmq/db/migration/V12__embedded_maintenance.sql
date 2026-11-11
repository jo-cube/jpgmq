CREATE TABLE jpgmq.maintenance_topics (
    topic_id bigint PRIMARY KEY REFERENCES jpgmq.topics(id),
    owner_id uuid,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    lease_until timestamptz,
    next_run timestamptz NOT NULL DEFAULT statement_timestamp(),
    partition_cursor integer NOT NULL DEFAULT 0 CHECK (partition_cursor >= 0),
    failures integer NOT NULL DEFAULT 0 CHECK (failures >= 0),
    last_error text,
    CHECK ((owner_id IS NULL) = (lease_until IS NULL))
);
INSERT INTO jpgmq.maintenance_topics(topic_id) SELECT id FROM jpgmq.topics;
CREATE FUNCTION jpgmq.initialize_maintenance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO jpgmq.maintenance_topics(topic_id) VALUES (NEW.id);
    RETURN NEW;
END;
$$;
CREATE TRIGGER initialize_maintenance AFTER INSERT ON jpgmq.topics
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_maintenance();
