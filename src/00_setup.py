CATALOG = "workspace"
SCHEMA = "retail_pulse"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")
dbutils.fs.mkdirs(f"/Volumes/{CATALOG}/{SCHEMA}/landing/orders")
print("Schema, volume and landing folder are ready.")

# Reference table 1: products
products = [
    ("P001", "Wireless Earbuds",  "Electronics", 1999.0),
    ("P002", "Smart Watch",       "Electronics", 4499.0),
    ("P003", "Power Bank",        "Electronics", 1299.0),
    ("P004", "Running Shoes",     "Fashion",     2999.0),
    ("P005", "Denim Jacket",      "Fashion",     2499.0),
    ("P006", "Cotton T-Shirt",    "Fashion",      599.0),
    ("P007", "Basmati Rice 5kg",  "Grocery",      749.0),
    ("P008", "Masala Tea 500g",   "Grocery",      299.0),
    ("P009", "Almonds 1kg",       "Grocery",      899.0),
    ("P010", "Air Fryer",         "Home",        5999.0),
    ("P011", "Bedsheet Set",      "Home",        1499.0),
    ("P012", "Table Lamp",        "Home",         899.0),
]
(spark.createDataFrame(products, "product_id string, product_name string, category string, base_price double")
      .write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.dim_products"))


# Reference table 2: customers
segments = ["Regular", "Premium", "New"]
customers = [(f"C{i:04d}", segments[i % 3], 2018 + (i % 8)) for i in range(1, 201)]
(spark.createDataFrame(customers, "customer_id string, segment string, signup_year int")
      .write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.dim_customers"))