INSERT INTO users (name, email)
SELECT
    'Name_' || i,
    'user_' || i || '@example.com'
FROM generate_series(1, 2000000) AS i;

INSERT INTO orders (user_id, product_name, quantity)
SELECT
    (random() * 2000000 + 1)::int AS user_id,
    'Product_' || (random() * 1000)::int,
    (random() * 5 + 1)::int
FROM generate_series(1, 5000000);
