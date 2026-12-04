from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder.appName("ingestion").getOrCreate()

def ingest_data():
    customers = spark.read.csv('data/raw/customers.csv',header=True,inferSchema=True)
    orders = spark.read.csv('data/raw/orders.csv',header=True,inferSchema=True)
    orderItems = spark.read.csv('data/raw/order_items.csv',header=True,inferSchema=True)
    payments = spark.read.csv('data/raw/payments.csv',header=True,inferSchema=True)
    products = spark.read.csv('data/raw/products.csv',header=True,inferSchema=True)
    returns = spark.read.csv('data/raw/returns.csv',header=True,inferSchema=True)
    counter  = {
    'customers' : customers,
    'orders' : orders,
    'order_items' : orderItems,
    'payments' : payments,
    'products' : products,
    'returns' : returns
    }

    return counter

# for name,df in counter.items() :
#     print(f"{name} row count : {df.count()} column count: {len(df.columns)}")

# customers row count : 658 column count: 7
# orders row count : 4220 column count: 9
# order_items row count : 10486 column count: 6
# payments row count : 4307 column count: 7
# products row count : 99 column count: 6
# returns row count : 410 column count: 8