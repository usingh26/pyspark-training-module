from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RestaurantManagementAnalytics") \
    .master("local[*]") \
    .getOrCreate()

print("Spark Version:", spark.version)

orders = spark.read.csv(
    "data/orders.csv",
    header=True,
    inferSchema=True
)

# print("Dataset Schema:")
# orders.printSchema()

# print("First 5 Orders:")
# orders.show(5)

# print("Total Number of Orders:")
# print(orders.count())



served_orders = orders.filter(orders.status == "SERVED")

high_value_orders = served_orders.filter(
    served_orders.total_amount > 500
)

selected_orders = high_value_orders.select(
    "order_id",
    "waiter_id",
    "total_amount"
)

print("Transformations created")

selected_orders.explain()

print("Filtered orders:")
selected_orders.show(5)


input("Press Enter to stop Spark...")

spark.stop()
