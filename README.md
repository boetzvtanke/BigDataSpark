# Лабораторная №2. ETL на Spark

[Задание](https://github.com/MAIStudents/BigDataSpark)

## Запуск

Выполнить из этой папки:

```bash
docker compose up -d --wait postgres clickhouse
docker compose build spark
docker compose run --rm spark
```

PostgreSQL при первом запуске загружает десять CSV из `data` в `public.mock_data`. PySpark читает эту таблицу по JDBC, собирает таблицу фактов и шесть измерений и записывает их в схему `star`. Затем Spark заново читает звезду из PostgreSQL и считает витрины по запросам из `reports.sql`. Повторный запуск обновляет модель и витрины.

Обе базы называются `pet_store`. PostgreSQL доступен на `localhost:5434`, ClickHouse по HTTP на `localhost:8123`. Пользователь и пароль — `student`.

## Витрины в ClickHouse

| Таблица | Что в ней лежит |
| --- | --- |
| `sales_by_product` | Продажи, рейтинг и число отзывов по названиям товаров, выручка по категориям |
| `sales_by_customer` | Выручка и средний чек по покупателям, число покупателей по странам |
| `sales_by_time` | Продажи за месяцы и годы, средний чек и изменение выручки к предыдущему периоду |
| `sales_by_store` | Выручка и средний чек по магазинам, продажи по городам и странам |
| `sales_by_supplier` | Выручка и средняя цена товара по поставщикам, продажи по странам |
| `product_quality` | Ранги товаров по рейтингу и отзывам, корреляция Пирсона между средним рейтингом и количеством проданных единиц |

Средний чек считается по строкам продаж. Товары, магазины и поставщики объединены по названиям для общих рейтингов. Для географических срезов берётся страна из каждой исходной строки. В данных три названия товаров, поэтому запрос топ-10 возвращает три строки. За 2021 год есть месячные данные, а годовой итог один.

## Проверка

```bash
docker compose exec postgres psql -U student -d pet_store
docker compose exec clickhouse clickhouse-client -u student --password student -d pet_store
```

В PostgreSQL:

```sql
SELECT count(*), sum(sale_total_price) FROM mock_data;
SELECT count(*), sum(total_price) FROM star.fact_sales;
```

В ClickHouse:

```sql
SELECT * FROM sales_by_product WHERE sales_rank <= 10 ORDER BY sales_rank;
SELECT * FROM sales_by_product WHERE section = 'category' ORDER BY revenue DESC;
SELECT * FROM sales_by_customer WHERE revenue_rank <= 10 ORDER BY revenue_rank;
SELECT country, customer_count FROM sales_by_customer
WHERE section = 'country' ORDER BY customer_count DESC;
SELECT * FROM sales_by_time ORDER BY period, period_start;
SELECT * FROM sales_by_store WHERE revenue_rank <= 5 ORDER BY revenue_rank;
SELECT * FROM sales_by_supplier WHERE revenue_rank <= 5 ORDER BY revenue_rank;
SELECT * FROM product_quality
WHERE highest_rating_rank = 1 OR lowest_rating_rank = 1 OR reviews_rank = 1
   OR section = 'correlation';
```
