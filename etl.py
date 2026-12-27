from base64 import b64encode
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType


PG_URL = "jdbc:postgresql://postgres:5432/pet_store"
PG_OPTIONS = {"user": "student", "password": "student", "driver": "org.postgresql.Driver"}
CLICKHOUSE_URL = "http://clickhouse:8123/"
CLICKHOUSE_AUTH = b64encode(b"student:student").decode("ascii")

DIMENSIONS = {
    "dim_customer": (
        "customer_id",
        """row_id AS customer_id, customer_first_name AS first_name,
        customer_last_name AS last_name, customer_age AS age, customer_email AS email,
        customer_country AS country, customer_postal_code AS postal_code,
        customer_pet_type AS pet_type, customer_pet_name AS pet_name,
        customer_pet_breed AS pet_breed""",
    ),
    "dim_seller": (
        "seller_id",
        """row_id AS seller_id, seller_first_name AS first_name,
        seller_last_name AS last_name, seller_email AS email, seller_country AS country,
        seller_postal_code AS postal_code""",
    ),
    "dim_product": (
        "product_id",
        """row_id AS product_id, product_name AS name, product_category AS category,
        pet_category, product_brand AS brand, product_weight AS weight,
        product_color AS color, product_size AS size, product_material AS material,
        product_description AS description, product_rating AS rating,
        product_reviews AS review_count, product_release_date AS release_date,
        product_expiry_date AS expiry_date""",
    ),
    "dim_store": (
        "store_id",
        """row_id AS store_id, store_name AS name, store_location AS location,
        store_city AS city, store_state AS state, store_country AS country,
        store_phone AS phone, store_email AS email""",
    ),
    "dim_supplier": (
        "supplier_id",
        """row_id AS supplier_id, supplier_name AS name, supplier_contact AS contact,
        supplier_email AS email, supplier_phone AS phone, supplier_address AS address,
        supplier_city AS city, supplier_country AS country""",
    ),
    "dim_date": (
        "sale_date",
        "sale_date, year(sale_date) AS year, month(sale_date) AS month, day(sale_date) AS day",
    ),
}

REPORTS = (
    "sales_by_product",
    "sales_by_customer",
    "sales_by_time",
    "sales_by_store",
    "sales_by_supplier",
    "product_quality",
)


def build_star(spark, connection):
    source = spark.read.jdbc(PG_URL, "public.mock_data", properties=PG_OPTIONS)
    source.createOrReplaceTempView("mock_data")

    statement = connection.createStatement()
    try:
        statement.execute("DROP SCHEMA IF EXISTS star_load CASCADE")
        statement.execute("CREATE SCHEMA star_load")

        for table, (key, columns) in DIMENSIONS.items():
            spark.sql(f"SELECT DISTINCT {columns} FROM mock_data").write.jdbc(
                PG_URL, f"star_load.{table}", properties=PG_OPTIONS
            )
            statement.execute(f"ALTER TABLE star_load.{table} ADD PRIMARY KEY ({key})")

        spark.sql("""
            SELECT row_id AS sale_id, sale_date, row_id AS customer_id,
                   row_id AS seller_id, row_id AS product_id, row_id AS store_id,
                   row_id AS supplier_id, sale_quantity AS quantity,
                   sale_total_price AS total_price, product_price AS listed_price,
                   product_quantity AS stock_quantity
            FROM mock_data
        """).write.jdbc(PG_URL, "star_load.fact_sales", properties=PG_OPTIONS)
        statement.execute("ALTER TABLE star_load.fact_sales ADD PRIMARY KEY (sale_id)")

        for table, (key, _) in DIMENSIONS.items():
            statement.execute(f"""
                ALTER TABLE star_load.fact_sales
                ALTER COLUMN {key} SET NOT NULL,
                ADD FOREIGN KEY ({key}) REFERENCES star_load.{table} ({key})
            """)

        connection.setAutoCommit(False)
        try:
            statement.execute("DROP SCHEMA IF EXISTS star CASCADE")
            statement.execute("ALTER SCHEMA star_load RENAME TO star")
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.setAutoCommit(True)
    finally:
        statement.close()


def clickhouse(query, data=b""):
    params = urlencode({"database": "pet_store", "query": query, "wait_end_of_query": "1"})
    request = Request(CLICKHOUSE_URL + "?" + params, data=data,
                      headers={"Authorization": "Basic " + CLICKHOUSE_AUTH})
    try:
        with urlopen(request, timeout=60) as response:
            response.read()
    except HTTPError as error:
        raise RuntimeError(error.read().decode("utf-8")) from error


def write_report(name, frame):
    types = {"string": "String", "int": "Int32", "bigint": "Int64",
             "double": "Float64", "date": "Date"}
    columns = []
    for field in frame.schema.fields:
        kind = field.dataType
        if isinstance(kind, DecimalType):
            sql_type = f"Decimal({kind.precision}, {kind.scale})"
        else:
            sql_type = types[kind.simpleString()]
        columns.append(f"{field.name} Nullable({sql_type})")

    # Самая большая витрина содержит около 10 тысяч строк.
    data = "\n".join(frame.toJSON().collect()).encode("utf-8")
    staging = f"{name}_load"
    clickhouse(f"DROP TABLE IF EXISTS {staging}")
    try:
        clickhouse(f"CREATE TABLE {staging} ({', '.join(columns)}) ENGINE = MergeTree ORDER BY tuple()")
        if data:
            clickhouse(f"INSERT INTO {staging} FORMAT JSONEachRow", data)
        clickhouse(f"CREATE TABLE IF NOT EXISTS {name} AS {staging}")
        clickhouse(f"EXCHANGE TABLES {name} AND {staging}")
    finally:
        clickhouse(f"DROP TABLE IF EXISTS {staging}")
    print(f"Готова витрина {name}", flush=True)


def build_reports(spark):
    for table in (*DIMENSIONS, "fact_sales"):
        spark.read.jdbc(PG_URL, f"star.{table}", properties=PG_OPTIONS).createOrReplaceTempView(table)

    queries = Path(__file__).with_name("reports.sql").read_text(encoding="utf-8")
    for query in queries.split(";"):
        if query.strip():
            spark.sql(query)

    for name in REPORTS:
        write_report(name, spark.table(name))


def main():
    spark = (SparkSession.builder.appName("Pet store ETL")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Блокировка на время загрузки при одновременном запуске двух джобов.
        jvm = spark.sparkContext._jvm
        jvm.java.lang.Class.forName(PG_OPTIONS["driver"])
        connection = jvm.java.sql.DriverManager.getConnection(
            PG_URL, PG_OPTIONS["user"], PG_OPTIONS["password"]
        )
        try:
            statement = connection.createStatement()
            try:
                statement.execute("SELECT pg_advisory_lock(hashtext('pet_store_spark_etl'))")
            finally:
                statement.close()
            build_star(spark, connection)
            print("Звезда загружена в PostgreSQL", flush=True)
            build_reports(spark)
        finally:
            connection.close()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
