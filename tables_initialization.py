# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

spark = SparkSession.builder.getOrCreate()

catalog = "workspace"
schema = "default"

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# -------------------------------------------------------------------
# PRODUCTS with Change Data Feed enabled
# -------------------------------------------------------------------
products_data = [
    (1, 'Laptop Pro 15', 'High-performance 15-inch laptop with 16GB RAM and 512GB SSD'),
    (2, 'Laptop Air 13', 'Lightweight 13-inch laptop designed for portability and efficiency'),
    (3, 'Noise-Canceling Headphones X2', 'Premium wireless ANC headphones with 30-hour battery life'),
    (4, '4K UltraSharp Monitor', '27-inch 4K resolution monitor with HDR and wide color gamut'),
    (5, 'Gaming Keyboard RGB', 'Mechanical keyboard with customizable RGB lighting and macro keys'),
    (6, 'Wireless Mouse Plus', 'Ergonomic wireless mouse with programmable buttons'),
    (7, 'Smartwatch Active', 'Fitness-focused smartwatch with heart-rate and sleep tracking'),
    (8, 'Bluetooth Speaker Mini', 'Portable speaker with deep bass and 12-hour battery life'),
    (9, 'USB-C Docking Station', 'Multi-port docking station supporting dual monitors'),
    (10, 'External SSD 1TB', 'High-speed portable SSD with USB-C connectivity'),
    (11, 'Gaming Laptop X20', 'High-end gaming laptop with RTX graphics'),
    (12, 'Smart Home Hub', 'Central controller for smart home devices'),
    (13, 'WiFi 6 Router Pro', 'High-speed router with long-range coverage'),
    (14, 'Ergo Office Chair', 'Ergonomic chair designed for long working hours'),
    (15, 'Portable Projector', 'Compact projector suitable for presentations and movies'),
    (16, 'Smart Thermostat', 'Eco-friendly thermostat with adaptive temperature control'),
    (17, 'Dash Cam Ultra', 'Front and rear camera with night vision'),
    (18, 'Action Camera 4K', 'Compact camera for extreme sports and outdoor use'),
    (19, 'Graphics Tablet M12', 'Tablet for digital drawing and design'),
    (20, 'Mechanical Pencil Set', 'High-quality mechanical pencils for designers'),
    (21, 'Noise Meter Precision', 'Accurate sound level measuring device'),
    (22, 'Drone Pro Max', '4K-capable drone with obstacle avoidance'),
    (23, 'Portable Power Bank 20000mAh', 'Large-capacity USB-C power bank'),
    (24, 'Foldable Phone X', 'High-end phone with 7-inch foldable display'),
    (25, 'Smart Light Bulb E27', 'Color-changing LED bulb with app control')
]

products_df = spark.createDataFrame(products_data, ["product_id", "product_name", "description"])
products_df.write.format("delta") \
    .option("delta.enableChangeDataFeed", "true") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.products")

# -------------------------------------------------------------------
# CUSTOMERS with Change Data Feed enabled
# -------------------------------------------------------------------
customers_data = [
    (1001, 'Alice Johnson', 'alice.johnson@example.com'),
    (1002, 'Bob Turner', 'bob.turner@example.com'),
    (1003, 'Carla Mendes', 'carla.mendes@example.com'),
    (1004, 'Daniel Young', 'daniel.young@example.com'),
    (1005, 'Emma Robinson', 'emma.robinson@example.com'),
    (1006, 'Frank Simons', 'frank.simons@example.com'),
    (1007, 'Grace Lee', 'grace.lee@example.com'),
    (1008, 'Hector Alvarez', 'hector.alvarez@example.com'),
    (1009, 'Ivy Chen', 'ivy.chen@example.com'),
    (1010, 'Jacob Miller', 'jacob.miller@example.com'),
    (1011, 'Karen Smith', 'karen.smith@example.com'),
    (1012, 'Liam Carter', 'liam.carter@example.com'),
    (1013, 'Mona Patel', 'mona.patel@example.com'),
    (1014, 'Nathan Brooks', 'nathan.brooks@example.com'),
    (1015, 'Olivia Myers', 'olivia.myers@example.com'),
    (1016, 'Paul Gomez', 'paul.gomez@example.com'),
    (1017, 'Queenie Ma', 'queenie.ma@example.com'),
    (1018, 'Ryan Jacobs', 'ryan.jacobs@example.com'),
    (1019, 'Sara Novak', 'sara.novak@example.com'),
    (1020, 'Thomas Clark', 'thomas.clark@example.com'),
    (1021, 'Uma Fitzgerald', 'uma.fitzgerald@example.com'),
    (1022, 'Victor Hale', 'victor.hale@example.com'),
    (1023, 'Wendy Soto', 'wendy.soto@example.com'),
    (1024, 'Xavier Ramos', 'xavier.ramos@example.com'),
    (1025, 'Yara Kingston', 'yara.kingston@example.com')
]

customers_df = spark.createDataFrame(customers_data, ["customer_id", "customer_name", "email"])
customers_df.write.format("delta") \
    .option("delta.enableChangeDataFeed", "true") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.customers")

# -------------------------------------------------------------------
# CUSTOMER LAST REVIEW with Change Data Feed enabled
# -------------------------------------------------------------------
reviews_data = [
    (1001, 1, 5, 'Amazing performance and battery life.'),
    (1002, 4, 4, 'Great monitor for design work.'),
    (1003, 3, 5, 'Best ANC headphones I have used.'),
    (1004, 7, 4, 'Very useful for tracking fitness.'),
    (1005, 10, 5, 'Super fast and lightweight SSD.'),
    (1006, 2, 3, 'Portable but a bit slow for heavy tasks.'),
    (1007, 5, 5, 'Great clicks and perfect lighting.'),
    (1008, 8, 4, 'Great sound quality for its size.'),
    (1009, 6, 4, 'Comfortable ergonomic mouse.'),
    (1010, 9, 5, 'Perfect for multi-monitor setups.'),
    (1011, 11, 5, 'Powerful gaming machine with no lag.'),
    (1012, 12, 4, 'Works well with Alexa and Google.'),
    (1013, 13, 4, 'Strong signal and easy setup.'),
    (1014, 14, 5, 'Very comfortable for long hours.'),
    (1015, 15, 4, 'Good brightness and portability.'),
    (1016, 16, 5, 'Saves power and learns my routine.'),
    (1017, 17, 4, 'Great dash cam for night driving.'),
    (1018, 18, 5, 'Amazing video quality for outdoor sports.'),
    (1019, 19, 5, 'Responsive and great for digital drawing.'),
    (1020, 20, 4, 'Smooth and precise pencils.'),
    (1021, 21, 5, 'Very accurate noise measurement.'),
    (1022, 22, 5, 'Stable flight and great 4K shots.'),
    (1023, 23, 4, 'Long battery and fast charging.'),
    (1024, 24, 5, 'Beautiful folding screen and fast performance.'),
    (1025, 25, 4, 'Bright colors and easy scheduling.')
]

reviews_df = spark.createDataFrame(reviews_data, ["customer_id", "product_id", "review_rating", "review_comment"]) \
    .withColumn("review_date", current_timestamp())

reviews_df.write.format("delta") \
    .option("delta.enableChangeDataFeed", "true") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{schema}.customer_last_review")

# -------------------------------------------------------------------
# JOIN TABLES
# -------------------------------------------------------------------
joined = spark.sql(f"""
SELECT 
    c.customer_name,
    p.product_name,
    p.description,
    r.review_rating,
    r.review_comment,
    r.review_date
FROM {catalog}.{schema}.customer_last_review r
JOIN {catalog}.{schema}.customers c USING(customer_id)
JOIN {catalog}.{schema}.products p USING(product_id)
ORDER BY customer_id
""")

display(joined)


# COMMAND ----------

