MODEL (
  name test_db.src_products,
  kind FULL,
  cron '@daily',
  grain product_id
);

SELECT
  product_id::INT AS product_id,
  product_name::TEXT AS product_name,
  price::DOUBLE AS price,
  category::TEXT AS category
FROM (
  VALUES
    (10, 'Widget A', 29.99, 'widgets'),
    (11, 'Widget B', 49.99, 'widgets'),
    (12, 'Gadget X', 99.99, 'gadgets'),
    (13, 'Gadget Y', 149.99, 'gadgets')
) AS t(product_id, product_name, price, category)
