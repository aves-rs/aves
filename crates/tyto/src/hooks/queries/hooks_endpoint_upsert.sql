INSERT INTO hooks_endpoint (id, address) VALUES (1, ?1)
ON CONFLICT(id) DO UPDATE SET address = excluded.address;
