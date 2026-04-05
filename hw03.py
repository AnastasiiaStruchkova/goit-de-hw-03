import os
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home'

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, round, col

spark = SparkSession.builder.appName("HW3").getOrCreate()

# Зчитуємо CSV файли
users = spark.read.csv("users.csv", header=True, inferSchema=True)
purchases = spark.read.csv("purchases.csv", header=True, inferSchema=True)
products = spark.read.csv("products.csv", header=True, inferSchema=True)

print("Етап 1 - Users:")
users.show()
print("Етап 1 - Purchases:")
purchases.show()
print("Етап 1 - Products:")
products.show()

# Видаляємо рядки з пропущеними значеннями
users = users.dropna()
purchases = purchases.dropna()
products = products.dropna()

print("Етап 2 - Users після очистки:")
users.show()
print("Етап 2 - Purchases після очистки:")
purchases.show()
print("Етап 2 - Products після очистки:")
products.show()

# Загальна сума покупок за категоріями
df = purchases.join(products, "product_id")

total_by_category = df.groupBy("category") \
    .agg(round(sum(df["quantity"] * df["price"]), 2).alias("total_sum"))

print("Етап 3 - Загальна сума покупок за категоріями:")
total_by_category.show()

# Сума покупок за категоріями для вікової групи 18-25
df_with_users = df.join(users, "user_id")
young_users = df_with_users.filter((df_with_users["age"] >= 18) & (df_with_users["age"] <= 25))

young_by_category = young_users.groupBy("category") \
    .agg(round(sum(young_users["quantity"] * young_users["price"]), 2).alias("total_sum_18_25"))

print("Етап 4 - Сума покупок за категоріями для групи 18-25:")
young_by_category.show()

# Частка кожної категорії від загальних витрат групи 18-25
total_young = young_by_category.agg(sum("total_sum_18_25").alias("grand_total")).collect()[0]["grand_total"]

young_percentage = young_by_category.withColumn(
    "percentage",
    round(col("total_sum_18_25") / total_young * 100, 2)
)

print("Етап 5 - Частка покупок за категоріями (18-25):")
young_percentage.show()

# Топ 3 категорії за відсотком витрат
top3 = young_percentage.orderBy(col("percentage").desc()).limit(3)

print("Етап 6 - Топ 3 категорії за витратами (18-25):")
top3.show()