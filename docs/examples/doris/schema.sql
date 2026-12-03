CREATE TABLE events (
    id INT NOT NULL,
    event_type VARCHAR(16) NOT NULL
)
DUPLICATE KEY (id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("replication_num" = "1");

INSERT INTO events (id, event_type) VALUES
    (101, 'click'),
    (102, 'view'),
    (103, 'click');
