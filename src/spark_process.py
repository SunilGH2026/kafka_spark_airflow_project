import sys
from pyspark.sql import SparkSession, functions as F, types as T
from common import run_dir

run_id = sys.argv[1]
spark = SparkSession.builder.appName('orders-demo').getOrCreate()
spark.sparkContext.setLogLevel('WARN')
schema = T.StructType([
    T.StructField('run_id', T.StringType()),
    T.StructField('order_id', T.IntegerType()),
    T.StructField('customer_id', T.IntegerType()),
    T.StructField('product', T.StringType()),
    T.StructField('quantity', T.IntegerType()),
    T.StructField('price', T.DoubleType()),
    T.StructField('order_timestamp', T.StringType()),
])
raw = (spark.read.format('kafka')
       .option('kafka.bootstrap.servers', 'kafka:9092')
       .option('subscribe', 'orders_raw')
       .option('startingOffsets', 'earliest')
       .option('endingOffsets', 'latest')
       .load())
orders = (raw.select(F.from_json(F.col('value').cast('string'), schema).alias('o'))
          .select('o.*').filter(F.col('run_id') == run_id).dropDuplicates(['run_id', 'order_id']))
valid = (orders.filter((F.col('order_id').isNotNull()) & (F.col('quantity') > 0) &
                       (F.col('price') >= 0) & F.col('product').isNotNull())
         .withColumn('total_amount', F.round(F.col('quantity') * F.col('price'), 2)))
path = run_dir(run_id) / 'orders'
valid.write.mode('overwrite').parquet(str(path))
print(f'Processed {valid.count()} orders into {path}')
spark.stop()
