-- Lookup customer info by name
CREATE OR REPLACE FUNCTION workspace.default.lookup_customer_info(
  input_customer_name STRING
)
RETURNS STRING
COMMENT "Returns metadata about a particular customer given the customer name, including the customer's email, ID, and last viewed product."
RETURN
SELECT CONCAT(
    'Customer ID: ', c.customer_id, ', ',
    'Customer Email: ', c.email, ', ',
    'Last Viewed Item: ', p.product_name
)
FROM workspace.default.customers c
LEFT JOIN workspace.default.customer_last_review r
    ON c.customer_id = r.customer_id
LEFT JOIN workspace.default.products p
    ON r.product_id = p.product_id
WHERE c.customer_name = input_customer_name
LIMIT 1;

-- Simple product description search
CREATE OR REPLACE FUNCTION workspace.default.product_description_search(
  query STRING
)
RETURNS TABLE
COMMENT "Returns up to 5 products whose descriptions contain the query string."
RETURN
SELECT product_id, product_name, description
FROM workspace.default.products
WHERE LOWER(description) LIKE CONCAT('%', LOWER(query), '%')
LIMIT 5;
