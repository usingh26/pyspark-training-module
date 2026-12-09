import time
from pyspark.sql import SparkSession
from pyspark import StorageLevel

spark = SparkSession.builder \
    .appName("RestaurantRDDPartB") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

orders_rdd = sc.textFile("data/orders.csv")

valid_orders = orders_rdd.filter(
    lambda line: not line.startswith("order_id,")
)

print("Original partitions:", valid_orders.getNumPartitions())
new_orders = valid_orders.repartition(4)
print("After repartition:", new_orders.getNumPartitions())
small_orders = new_orders.coalesce(2)
print("After coalesce:", small_orders.getNumPartitions())

start = time.time()

print("Without cache:", valid_orders.count())
print("Without cache:", valid_orders.count())
print("Without cache:", valid_orders.count())

without_cache_time = time.time() - start
cached_orders = valid_orders.cache()

start = time.time()

print("With cache:", cached_orders.count())
print("With cache:", cached_orders.count())
print("With cache:", cached_orders.count())

with_cache_time = time.time() - start

print("Without cache time:", without_cache_time)
print("With cache time:", with_cache_time)

waiter_names = {
    1: "Rahul",
    2: "Amit",
    3: "Priya",
    4: "Neha",
    5: "Rohit"
}

broadcast_names = sc.broadcast(waiter_names)

waiter_orders = valid_orders.map(
    lambda line: line.split(",")
).filter(
    lambda fields: len(fields) == 6 and fields[2].isdigit()
).map(
    lambda fields: (
        fields[0],
        broadcast_names.value.get(int(fields[2]), "Unknown"),
        fields[5]
    )
)

print("Orders with waiter names:")
print(waiter_orders.take(5))

invalid_count = sc.accumulator(0)

def check_order(line):
    fields = line.split(",")

    if len(fields) != 6:
        invalid_count.add(1)
    elif fields[2] == "" or fields[5] == "":
        invalid_count.add(1)

    return line

checked_orders = valid_orders.map(check_order)

checked_orders.count()

print("Invalid orders:", invalid_count.value)

cached_orders.unpersist()
input("Press any key to exit")

spark.stop()
