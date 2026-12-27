CREATE OR REPLACE TEMP VIEW sales AS
SELECT f.quantity, f.total_price, f.listed_price, d.sale_date, d.year,
       p.name AS product_name, p.category AS category, p.rating, p.review_count,
       c.customer_id, c.email AS customer_email,
       concat(c.first_name, ' ', c.last_name) AS customer_name,
       c.country AS customer_country,
       st.name AS store_name, st.city AS store_city, st.country AS store_country,
       sp.name AS supplier_name, sp.country AS supplier_country
FROM fact_sales f
JOIN dim_date d ON f.sale_date = d.sale_date
JOIN dim_product p ON f.product_id = p.product_id
JOIN dim_customer c ON f.customer_id = c.customer_id
JOIN dim_store st ON f.store_id = st.store_id
JOIN dim_supplier sp ON f.supplier_id = sp.supplier_id;

CREATE OR REPLACE TEMP VIEW sales_by_product AS
WITH totals AS (
    SELECT CASE WHEN product_name IS NULL THEN 'category' ELSE 'product' END AS section,
           product_name, category, sum(quantity) AS units_sold,
           sum(total_price) AS revenue, round(avg(rating), 3) AS average_rating,
           sum(review_count) AS review_count
    FROM sales
    GROUP BY GROUPING SETS ((product_name), (category))
)
SELECT *,
       CASE WHEN section = 'product' THEN
           row_number() OVER (PARTITION BY section ORDER BY units_sold DESC, product_name)
       END AS sales_rank
FROM totals;

CREATE OR REPLACE TEMP VIEW sales_by_customer AS
WITH totals AS (
    SELECT CASE WHEN customer_email IS NULL THEN 'country' ELSE 'customer' END AS section,
           customer_email, customer_name, customer_country AS country,
           count(DISTINCT customer_id) AS customer_count, count(*) AS sales_count,
           sum(total_price) AS revenue, round(avg(total_price), 2) AS average_check
    FROM sales
    GROUP BY GROUPING SETS ((customer_email, customer_name, customer_country), (customer_country))
)
SELECT *,
       CASE WHEN section = 'customer' THEN
           row_number() OVER (PARTITION BY section ORDER BY revenue DESC, customer_email)
       END AS revenue_rank
FROM totals;

CREATE OR REPLACE TEMP VIEW sales_by_time AS
WITH periods AS (
    SELECT trunc(sale_date, 'MM') AS month_start, make_date(year, 1, 1) AS year_start,
           quantity, total_price
    FROM sales
), totals AS (
    SELECT CASE WHEN month_start IS NULL THEN 'year' ELSE 'month' END AS period,
           coalesce(month_start, year_start) AS period_start,
           count(*) AS sales_count, sum(quantity) AS units_sold,
           sum(total_price) AS revenue, round(avg(total_price), 2) AS average_check
    FROM periods
    GROUP BY GROUPING SETS ((month_start), (year_start))
), comparison AS (
    SELECT *,
           lag(revenue) OVER (PARTITION BY period ORDER BY period_start) AS previous_revenue
    FROM totals
)
SELECT *, revenue - previous_revenue AS revenue_change
FROM comparison;

CREATE OR REPLACE TEMP VIEW sales_by_store AS
WITH totals AS (
    SELECT CASE WHEN store_name IS NOT NULL THEN 'store'
                WHEN store_city IS NOT NULL THEN 'city' ELSE 'country' END AS section,
           store_name, store_city AS city, store_country AS country,
           count(*) AS sales_count, sum(quantity) AS units_sold,
           sum(total_price) AS revenue, round(avg(total_price), 2) AS average_check
    FROM sales
    GROUP BY GROUPING SETS ((store_name), (store_city, store_country), (store_country))
)
SELECT *,
       CASE WHEN section = 'store' THEN
           row_number() OVER (PARTITION BY section ORDER BY revenue DESC, store_name)
       END AS revenue_rank
FROM totals;

CREATE OR REPLACE TEMP VIEW sales_by_supplier AS
WITH totals AS (
    SELECT CASE WHEN supplier_name IS NULL THEN 'country' ELSE 'supplier' END AS section,
           supplier_name, supplier_country AS country, count(*) AS sales_count,
           sum(quantity) AS units_sold, sum(total_price) AS revenue,
           round(avg(listed_price), 2) AS average_product_price
    FROM sales
    GROUP BY GROUPING SETS ((supplier_name), (supplier_country))
)
SELECT *,
       CASE WHEN section = 'supplier' THEN
           row_number() OVER (PARTITION BY section ORDER BY revenue DESC, supplier_name)
       END AS revenue_rank
FROM totals;

CREATE OR REPLACE TEMP VIEW product_quality AS
WITH products AS (
    SELECT product_name, avg(CAST(rating AS DECIMAL(12,8))) AS average_rating,
           sum(review_count) AS review_count, sum(quantity) AS units_sold
    FROM sales
    GROUP BY product_name
)
SELECT 'product' AS section, product_name, round(average_rating, 3) AS average_rating,
       review_count, units_sold,
       dense_rank() OVER (ORDER BY average_rating DESC) AS highest_rating_rank,
       dense_rank() OVER (ORDER BY average_rating) AS lowest_rating_rank,
       dense_rank() OVER (ORDER BY review_count DESC) AS reviews_rank,
       NULL AS rating_sales_correlation
FROM products
UNION ALL
SELECT 'correlation', NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       round(corr(average_rating, units_sold), 6)
FROM products;
