\set ON_ERROR_STOP on
BEGIN;
SET LOCAL datestyle = 'ISO, MDY';

CREATE TABLE mock_data (
    id integer NOT NULL,
    customer_first_name text NOT NULL,
    customer_last_name text NOT NULL,
    customer_age integer NOT NULL,
    customer_email text NOT NULL,
    customer_country text NOT NULL,
    customer_postal_code text,
    customer_pet_type text NOT NULL,
    customer_pet_name text NOT NULL,
    customer_pet_breed text NOT NULL,
    seller_first_name text NOT NULL,
    seller_last_name text NOT NULL,
    seller_email text NOT NULL,
    seller_country text NOT NULL,
    seller_postal_code text,
    product_name text NOT NULL,
    product_category text NOT NULL,
    product_price numeric(10,2) NOT NULL,
    product_quantity integer NOT NULL,
    sale_date date NOT NULL,
    sale_customer_id integer NOT NULL,
    sale_seller_id integer NOT NULL,
    sale_product_id integer NOT NULL,
    sale_quantity integer NOT NULL,
    sale_total_price numeric(10,2) NOT NULL,
    store_name text NOT NULL,
    store_location text NOT NULL,
    store_city text NOT NULL,
    store_state text,
    store_country text NOT NULL,
    store_phone text NOT NULL,
    store_email text NOT NULL,
    pet_category text NOT NULL,
    product_weight numeric(5,1) NOT NULL,
    product_color text NOT NULL,
    product_size text NOT NULL,
    product_brand text NOT NULL,
    product_material text NOT NULL,
    product_description text NOT NULL,
    product_rating numeric(2,1) NOT NULL,
    product_reviews integer NOT NULL,
    product_release_date date NOT NULL,
    product_expiry_date date NOT NULL,
    supplier_name text NOT NULL,
    supplier_contact text NOT NULL,
    supplier_email text NOT NULL,
    supplier_phone text NOT NULL,
    supplier_address text NOT NULL,
    supplier_city text NOT NULL,
    supplier_country text NOT NULL,
    source_file integer NOT NULL DEFAULT current_setting('lab.source_file')::integer,
    row_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    UNIQUE (source_file, id)
);

DO $$
DECLARE
    file_number integer;
    file_path text;
BEGIN
    FOR file_number IN 0..9 LOOP
        file_path := CASE WHEN file_number = 0 THEN '/data/MOCK_DATA.csv'
                          ELSE format('/data/MOCK_DATA (%s).csv', file_number)
                     END;
        PERFORM set_config('lab.source_file', file_number::text, true);
        EXECUTE format('COPY mock_data (
            id, customer_first_name, customer_last_name, customer_age, customer_email,
            customer_country, customer_postal_code, customer_pet_type, customer_pet_name,
            customer_pet_breed, seller_first_name, seller_last_name, seller_email,
            seller_country, seller_postal_code, product_name, product_category, product_price,
            product_quantity, sale_date, sale_customer_id, sale_seller_id, sale_product_id,
            sale_quantity, sale_total_price, store_name, store_location, store_city, store_state,
            store_country, store_phone, store_email, pet_category, product_weight,
            product_color, product_size, product_brand, product_material, product_description,
            product_rating, product_reviews, product_release_date, product_expiry_date,
            supplier_name, supplier_contact, supplier_email, supplier_phone, supplier_address,
            supplier_city, supplier_country
        ) FROM %L WITH (FORMAT csv, HEADER true)', file_path);
    END LOOP;
END $$;

COMMIT;
