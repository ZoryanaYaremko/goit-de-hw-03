from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, sum as spark_sum, round

# 1. Ініціалізація Spark
spark: SparkSession = SparkSession.builder.appName("goit-de-hw-03").master("local[*]").getOrCreate()

# -------------------------------
# Завдання 1. Завантаження CSV
# -------------------------------
users: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv("../data/users.csv")
purchases: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv("../data/purchases.csv")
products: DataFrame = spark.read.option("header", "true").option("inferSchema", "true").csv("../data/products.csv")

print("Users:"); users.show(5)
print("Purchases:"); purchases.show(5)
print("Products:"); products.show(5)

# -------------------------------
# Завдання 2. Очищення даних
# -------------------------------
users = users.dropna()
purchases = purchases.dropna()
products = products.dropna()

print("Users після очищення:"); users.show(5)
print("Purchases після очищення:"); purchases.show(5)
print("Products після очищення:"); products.show(5)

# -------------------------------
# Завдання 3. Загальна сума покупок за категоріями
# -------------------------------
purchases_products = purchases.join(products, on="product_id", how="inner")
total_by_category = purchases_products.withColumn("total", col("quantity") * col("price")) \
    .groupBy("category") \
    .agg(spark_sum("total").alias("total_spent")) \
    .orderBy(col("total_spent").desc())

print("Завдання 3. Сума покупок за категоріями:")
total_by_category.show()

# -------------------------------
# Завдання 4. Сума покупок за категоріями (вік 18–25)
# -------------------------------
purchases_users_products = purchases.join(users, on="user_id", how="inner").join(products, on="product_id", how="inner")

age_18_25 = purchases_users_products.filter((col("age") >= 18) & (col("age") <= 25))
total_by_category_18_25 = age_18_25.withColumn("total", col("quantity") * col("price")) \
    .groupBy("category") \
    .agg(spark_sum("total").alias("total_spent")) \
    .orderBy(col("total_spent").desc())

print("Завдання 4. Сума покупок за категоріями (вік 18–25):")
total_by_category_18_25.show()

# -------------------------------
# Завдання 5. Частка покупок (18–25 років)
# -------------------------------
total_spent_18_25 = total_by_category_18_25.agg(spark_sum("total_spent")).collect()[0][0]

share_by_category_18_25 = total_by_category_18_25.withColumn(
    "percentage", round((col("total_spent") / total_spent_18_25) * 100, 2)
).orderBy(col("percentage").desc())

print("Завдання 5. Частка покупок (18–25):")
share_by_category_18_25.show()

# -------------------------------
# Завдання 6. Топ-3 категорії для віку 18–25
# -------------------------------
top3_categories = share_by_category_18_25.limit(3)

print("Завдання 6. Топ-3 категорії за витратами (18–25):")
top3_categories.show()

# Зупинка Spark
spark.stop()
