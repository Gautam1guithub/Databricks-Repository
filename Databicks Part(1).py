# Databricks notebook source
# /Volumes/project_catalog/project_schema/project_volume/yellow_tripdata_2023-01.parquet

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, LongType, StringType,IntegerType,DoubleType


schema = StructType([
    StructField("VendorID", IntegerType(), True),
    StructField("tpep_pickup_datetime", LongType(), True),   
    StructField("tpep_dropoff_datetime", LongType(), True),  
    StructField("passenger_count", DoubleType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("RatecodeID", DoubleType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", DoubleType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("payment_type", IntegerType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("airport_fee", DoubleType(), True),
    StructField("fare_amount_str", StringType(), True),
    StructField("total_amount_str", StringType(), True)
])

# COMMAND ----------

df = spark.read.schema(schema).parquet("/Volumes/project_catalog/project_schema/project_volume/yellow_tripdata_2023-01.parquet")
df.display()

# COMMAND ----------

from pyspark.sql.functions import current_date

df =df.withColumn("current_date",current_date())
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Change column tpep_pickup_datetime and tpep_dropoff_datetime to date and time 
# MAGIC
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import col

df = (df.withColumn(
    "tpep_pickup_datetime",
    (col("tpep_pickup_datetime") / 1_000_000_000).cast("timestamp")
)
    .withColumn(
    "tpep_dropoff_datetime",
    (col("tpep_dropoff_datetime") / 1_000_000_000).cast("timestamp")
)
)
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # TO remove Null values from Pickup and dropof location 

# COMMAND ----------

from pyspark.sql import functions as F

df_filter =df.filter(F.col("PULocationID").isNull() & F.col("DOLocationID").isNull())
df_filter.display()

# COMMAND ----------

# MAGIC %md
# MAGIC There is no Null values in both columns 

# COMMAND ----------

from pyspark.sql.functions import col

df_filter1= df.filter(
    col("tpep_pickup_datetime") > col("tpep_dropoff_datetime")
)

df_filter1.display()


# COMMAND ----------

# MAGIC %md
# MAGIC There is no rows where pickup time is greater then dropof time

# COMMAND ----------

from pyspark.sql.functions import timestamp_diff, col

df = df.withColumn("diff_in_minutes", timestamp_diff("minute", col("tpep_pickup_datetime"), col("tpep_dropoff_datetime")))

df.display()


# COMMAND ----------

df_hours =df.filter(col("diff_in_minutes")<=300)
df_hours.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Filter rows where 'Total_amount' column is not an empty string

# COMMAND ----------

from pyspark.sql.functions import col, trim

filtered_df = df.filter(trim(col("total_amount")) == "")
filtered_df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC # filter tip_amount where  empmty string

# COMMAND ----------

from pyspark.sql.functions import col, trim

filtered_tip_amount = df.filter(trim(col("tip_amount")) == "")
filtered_tip_amount.display()


# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC # Filter total_amount and tip_amount where null

# COMMAND ----------

df_total_null = df.filter(col("total_amount").isNull()).display()
df_tip_null   = df.filter(col("tip_amount").isNull()).display()


# COMMAND ----------

# MAGIC %md
# MAGIC # Find week daya and their names

# COMMAND ----------

from pyspark.sql.functions import dayofweek,when,col

df = df.withColumn("weekday_num", dayofweek(col("tpep_pickup_datetime")))


# COMMAND ----------

df = df.withColumn(
    "weekday_name",
    when(col("weekday_num") == 1, "Sunday")
    .when(col("weekday_num") == 2, "Monday")
    .when(col("weekday_num") == 3, "Tuesday")
    .when(col("weekday_num") == 4, "Wednesday")
    .when(col("weekday_num") == 5, "Thursday")
    .when(col("weekday_num") == 6, "Friday")
    .when(col("weekday_num") == 7, "Saturday")
    .otherwise("Unknown")
)

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #  if trip distance 0-4km then category  5-7 category 2 more then 8 category 3
# MAGIC  #  you need to get the total trips we have got in each category 

# COMMAND ----------

df =df.withColumn("Category",
                  when((col("trip_distance")>=0) & (col("trip_distance")<=4),"category 1")
                  .when((col("trip_distance")>=5) & (col("trip_distance")<=7),"category 2")
                  .when((col("trip_distance")>8),"category 3")
                  .otherwise("unknown")
)
df.display()                 

# COMMAND ----------

# MAGIC %md
# MAGIC # The total trips we have got in each category 

# COMMAND ----------

from pyspark.sql.functions import count

df_total_trips =df.groupby("Category")\
    .agg(count("Category").alias("total_trips"))

df_total_trips.display()

# COMMAND ----------

df1 =spark.read.format("csv")\
    .option("header","True")\
    .load("/Volumes/project_catalog/project_schema/project_volume/taxi_zone_lookup.csv")
df1.display()

# COMMAND ----------

df1 =df1.withColumnRenamed("LocationID","PULocationID")
df1.display()

# COMMAND ----------

df_join =df.join(df1,on ="PULocationID",how ='inner')
df_join.display()

# COMMAND ----------

df_join.printSchema()


# COMMAND ----------

# DBTITLE 1,Pickup hour column added
from pyspark.sql.functions import hour

df_join = df_join.withColumn("Pickup_hr", hour(col("tpep_pickup_datetime")))
df_join.display()

# COMMAND ----------

# Remove rows where ALL columns are null
df_join = df_join.dropna()

# COMMAND ----------

# DBTITLE 1,Top 7 pickup hours by total rides
from pyspark.sql.window import Window
from pyspark.sql.functions import count, col

w = Window.partitionBy("Pickup_hr","zone")
df_rides = df_join.withColumn("total_rides", count("*").over(w))
df_rides.display()


df_rides.select("Pickup_hr","Zone","total_rides").orderBy(col("total_rides").desc()).limit(7).display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Find total_rides in each hour

# COMMAND ----------

from pyspark.sql.functions import desc

rides_per_hour = df_join.groupBy("Pickup_hr") \
    .agg(count("*").alias("total_rides")) \
    .orderBy(desc("total_rides"))    
rides_per_hour.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # find total_rides zone in each hours

# COMMAND ----------

rides_per_hour = df_join.groupBy("Pickup_hr","Zone") \
    .agg(count("*").alias("total_rides")) \
    .orderBy(desc("total_rides"))\
    .limit(7)    
rides_per_hour.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #  find out the top 2 puzone(pickup zone) per month where the average of total_fair should be the value between 8-16 
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import col, month, avg, row_number,window

df_month = df_join.withColumn("pickup_month", month(col("tpep_pickup_datetime")))


# COMMAND ----------

df_avg = (
    df_month
    .groupBy("pickup_month","Zone")
    .agg(avg("total_amount").alias("avg_total_fare"))

)

df_avg.display()

# COMMAND ----------

df_filtered = df_avg.filter(
    (col("avg_total_fare") >= 8) & (col("avg_total_fare") <= 16)
)

# COMMAND ----------

window_spec = Window.partitionBy("pickup_month") \
                    .orderBy(col("avg_total_fare").desc())

df_top2 = (
    df_join
    .withColumn("rank", row_number().over(window_spec))
    .filter(col("rank") <= 2)
)
df_top2.display()

# COMMAND ----------

df1.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Top Zone per Borough

# COMMAND ----------

window_function =Window.partitionBy(col("Borough")).orderBy(col("PULocationID").desc())


df_top_zone =(df1.withColumn("top_borough",row_number().over(window_function))
  .filter(col("top_borough") ==1)

)


df_top_zone.display()  

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

wind_func = Window.partitionBy("Borough") \
                  .orderBy(col("Zone").desc())

df_rowNumber =df1.withColumn("row_number",row_number().over(wind_func))


df_rowNumber.display()  


# COMMAND ----------

# MAGIC %md
# MAGIC # Find the first zone (alphabetically) in each Borough.

# COMMAND ----------

window_func =Window.partitionBy("Borough").orderBy("Zone")

df_topZone =(df1.withColumn("top_zone",row_number().over(window_func)))\
  .filter(col("top_zone") ==1)

df_topZone.select("Borough","Zone").display()  

# COMMAND ----------

# MAGIC %md
# MAGIC # Within each service_zone, assign a rank to zones ordered by Zone

# COMMAND ----------

from pyspark.sql.functions import rank,dense_rank

window_func =Window.partitionBy("service_zone").orderBy("Zone")

df1topservicezone =df1.withColumn("rank",rank().over(window_func))

df1topservicezone.select("service_zone","rank").display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Find the top 2 zones in each Borough based on alphabetical order of Zone.

# COMMAND ----------

window_func =Window.partitionBy("Borough").orderBy("Zone")

df_rank=(df1.withColumn("rank",row_number().over(window_func)))\
  .filter(col("rank") <=2)

df_rank.select("Borough","Zone","rank").display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Remove duplicate Zone names within each Borough, keeping only one record per zone.

# COMMAND ----------

# MAGIC %md
# MAGIC df_unique = df.dropDuplicates(["Borough", "Zone"])
# MAGIC
# MAGIC df_unique.display()

# COMMAND ----------

window_func = Window.partitionBy("Borough", "Zone").orderBy(col("Zone"))

df_unique = (
    df1.withColumn("rn", row_number().over(window_func))
      .filter(col("rn") == 1)
      .drop("rn")
)

df_unique.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # For each service_zone, display:
# MAGIC
# MAGIC # Zone
# MAGIC
# MAGIC # Previous Zone (alphabetically)

# COMMAND ----------

from pyspark.sql.functions import lag,lead,col

window_func =Window.partitionBy("service_zone").orderBy("zone")

df_lag =df1.withColumn("previous_zone",lag(col("zone")).over(window_func))

df_lag.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Within each Borough, assign:
# MAGIC
# MAGIC # dense_rank to zones by alphabetical order
# MAGIC # Explain how this differs from row_number.

# COMMAND ----------

window_func =Window.partitionBy("Borough").orderBy(col("zone").desc())

df_rowRank =df1.withColumn("rank",rank().over(window_func))\
               .withColumn("row_number",row_number().over(window_func))

df_rowRank.select("Borough","zone","rank","row_number").display()               

# COMMAND ----------

# MAGIC %md
# MAGIC # For each Borough, identify zones whose name is same as the previous row’s zone.

# COMMAND ----------

window_func =Window.partitionBy("Borough").orderBy("zone")


df_ =(df1.withColumn("previous_zone",lag(col("zone")).over(window_func))\
  .filter(col("previous_zone") ==col("zone"))
)

df_.display()  

# COMMAND ----------

# MAGIC %md
# MAGIC There is no rows where the previous_zone and current_zone is same

# COMMAND ----------

# MAGIC %md
# MAGIC # For each service_zone, show:
# MAGIC
# MAGIC # Zone
# MAGIC
# MAGIC # Total number of zones in that service_zone
# MAGIC
# MAGIC # Zone rank within service_zone

# COMMAND ----------

from pyspark.sql.functions import count

window_rank = Window.partitionBy("service_zone").orderBy("Zone")
window_count = Window.partitionBy("service_zone")

df__ = (
    df1
    .withColumn("zone_rank", rank().over(window_rank))
    .withColumn("total_zones", count("Zone").over(window_count))
)

df__.display()