from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RestaurantRDDPartA") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

numbers = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]

numbers_rdd = sc.parallelize(numbers)

squared_rdd = numbers_rdd.map(lambda x: x * x)

even_rdd = squared_rdd.filter(lambda x: x % 2 == 0)

print("Squared even numbers:", even_rdd.collect())

print("Total numbers:", numbers_rdd.count())

print("First three numbers:", numbers_rdd.take(3))

total = numbers_rdd.reduce(lambda a, b: a + b)

print("Total:", total)

orders_rdd = sc.textFile("data/orders.csv")

valid_orders = orders_rdd.filter(
    lambda line: not line.startswith("order_id,")
)

valid_orders = valid_orders.filter(
    lambda line: len(line.split(",")) == 6
)

status_pairs = valid_orders.map(
    lambda line: (line.split(",")[4].strip().upper(), 1)
)

status_counts = status_pairs.reduceByKey(
    lambda a, b: a + b
)

print("Order count by status:")

for status, count in status_counts.take(10):
    print(status, count)

words_rdd = valid_orders.flatMap(
    lambda line: line.split(",")
)

print("Sample CSV fields:", words_rdd.take(10))

print("Total CSV fields:", words_rdd.count())

input("Press Enter to stop Spark...")

spark.stop()
