-- Run each statement in order on one connection with autocommit enabled.
CREATE TABLE stops (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE legs (
    id INTEGER PRIMARY KEY,
    origin INTEGER NOT NULL REFERENCES stops(id),
    destination INTEGER NOT NULL REFERENCES stops(id),
    mode TEXT NOT NULL,
    minutes INTEGER NOT NULL
);
CREATE INDEX legs_outgoing ON legs(origin);
CREATE TEMP PROPERTY GRAPH airport
    VERTEX TABLES (stops)
    EDGE TABLES (legs SOURCE KEY (origin) REFERENCES stops
                      DESTINATION KEY (destination) REFERENCES stops);

INSERT INTO stops (id, name) VALUES
    (1, 'Harbor'), (2, 'Market'), (3, 'Central'), (4, 'Airport');
INSERT INTO legs (id, origin, destination, mode, minutes) VALUES
    (10, 1, 2, 'metro', 4),
    (20, 2, 3, 'metro', 4),
    (30, 3, 4, 'metro', 4),
    (40, 1, 4, 'ferry', 25);

-- Fewest legs. The direct ferry takes 25 minutes.
SELECT graph_path('airport', 1, 4) AS stops,
       graph_cost('airport', 1, 4, 'minutes', 'mode', 'ferry') AS ferry_minutes;

-- Fastest trip. The metro takes 12 minutes via Market and Central.
SELECT graph_path('airport', 1, 4, 'minutes') AS stops,
       graph_cost('airport', 1, 4, 'minutes') AS minutes;

-- Weekend repairs. Replace the first metro leg with a bus to Central.
UPDATE legs SET destination = 3, mode = 'bus', minutes = 10 WHERE id = 10;
SELECT graph_path('airport', 1, 4, 'minutes') AS stops,
       graph_cost('airport', 1, 4, 'minutes') AS minutes;

-- No metro leaves Harbor. A metro-only search returns NULL.
SELECT graph_path('airport', 1, 4, 'minutes', 'mode', 'metro') AS stops;

-- Restore weekday service.
UPDATE legs SET destination = 2, mode = 'metro', minutes = 4 WHERE id = 10;
SELECT graph_path('airport', 1, 4, 'minutes') AS stops,
       graph_cost('airport', 1, 4, 'minutes') AS minutes;

-- Only short bus or metro legs qualify. Show which service to board at each stop.
CREATE TEMP PROPERTY GRAPH short_legs
    VERTEX TABLES (stops)
    EDGE TABLES (legs WHERE mode IN ('bus', 'metro') AND minutes <= 10
                      SOURCE KEY (origin) REFERENCES stops
                      DESTINATION KEY (destination) REFERENCES stops);
SELECT graph_path('short_legs', 1, 4, 'minutes') AS stops,
       graph_edges('short_legs', 1, 4, 'minutes') AS services,
       graph_cost('short_legs', 1, 4, 'minutes') AS minutes;
