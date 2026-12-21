# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %run /Workspace/consolidated_pipeline/setup_scripts/utilities

# COMMAND ----------

print(bronze_schema, silver_schema, gold_schema)

# COMMAND ----------

dbutils.widgets.text('catalog','fmcg','Catalog')
dbutils.widgets.text('data_source','customers','Data Source')

# COMMAND ----------

print(dbutils.widgets.get('catalog'))

# COMMAND ----------

catalog = dbutils.widgets.get('catalog')
data_source = dbutils.widgets.get('data_source')
base_path = f'/Volumes/fmcg/default/incr_volumes/full_load/{data_source}/*.csv'
print(base_path)

# COMMAND ----------

# DBTITLE 1,read source file data
df = (spark.read.format('csv')
        .option('header',True)
        .option('inferSchema',True)
        .load(base_path)
        .withColumn('read_timeStamp', F.current_timestamp())
        .withColumn('file_size_in_MB',F.round((F.col('_metadata.file_size').cast('int'))/F.lit(1000000),6))
        .select('*', '_metadata.file_name')
)       
df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# DBTITLE 1,write df to table
df.write.format('delta')\
    .option('delta.enableChangeDataFeed', 'true')\
    .mode('overwrite')\
    .saveAsTable(f'{catalog}.{bronze_schema}.{data_source}')    

# COMMAND ----------

df_bronze = spark.sql("select * from fmcg.bronze.customers")
df_bronze.display()

# COMMAND ----------

# DBTITLE 1,drop dup
df_dup = df_bronze.groupBy(F.col('customer_id')).count().filter(F.col('count')>1)

df_dup.display()
print(f'total row count before du-dup: {df_bronze.count()}')
df_silver = df_bronze.dropDuplicates(['customer_id'])
print(f'total row count after de-dup: {df_silver.count()}')

# COMMAND ----------

df_bronze_dup = df_bronze.join(df_dup, on='customer_id', how='left_semi' )
df_bronze_dup.display()

# COMMAND ----------

display(
    df_silver.filter(F.col('customer_name') != F.trim(F.col('customer_name')))
)

# COMMAND ----------

# DBTITLE 1,trim customer names
df_silver = df_silver.withColumn('customer_name',
            F.trim(F.col("customer_name")))

# COMMAND ----------

df_silver.select('city').distinct().show()

# COMMAND ----------

# DBTITLE 1,city name standardize
city_names_mapping = {
    'Bengaluruu':'Bengaluru',
    'Bengalore':'Bengaluru',

    'Hyderabadd':'Hyderabad',
    'Hyderbad':'Hyderabad',

    'NewDelhee':'New Delhi',
    'NewDelhi':'New Delhi',
    'NewDheli':'New Delhi'
}
expected = ['Bengaluru', 'Hyderabad', 'New Delhi']

df_silver = df_silver\
            .replace(city_names_mapping, subset=['city'])\
            .withColumn(
                'city',
                F.when(F.col('city').isNull(), None)
                    .when(F.col('city').isin(expected), F.col('city'))
                    .otherwise(None)
                )
                
df_silver.display()                

# COMMAND ----------

df_silver.select('city').distinct().show()

# COMMAND ----------

# DBTITLE 1,cust name case handling
df_silver.select('customer_name').distinct().show()
print(df_bronze.select('customer_name').distinct().count())
df_silver = df_silver\
            .withColumn(
                'customer_name',
                F.when(F.col('customer_name').isNull(), None)
                 .otherwise(F.initcap(F.col('customer_name'))
                )
            )
print(df_silver.select('customer_name').distinct().count())
df_silver.display()                 

# COMMAND ----------

# DBTITLE 1,city Null handling
display(df_silver.filter(F.col('city').isNull()))

# COMMAND ----------

customer_names_without_city = ["Sprintx Nutrition","Zenathlete Foods",'Primefuel Nutrition','Recovery Lane']
df_silver.filter(F.col("customer_name").isin(customer_names_without_city)).display()

# COMMAND ----------

city_null_mapping = {
    789403 : 'New Delhi',
    789420 : 'Bengaluru',
    789521 : 'Hyderabad',
    789603 : 'Hyderabad'
}
df_fix = spark.createDataFrame(
    [(k,v) for k,v in city_null_mapping.items()],
    ['customer_id', 'fixed_city']
)

df_silver = df_silver\
            .join(df_fix, on='customer_id', how='left')\
            .withColumn(
                'city',
                F.coalesce('city','fixed_city')
            )

df_silver.display()            



# COMMAND ----------

df_silver.filter(F.col('city').isNotNull()).display()

# COMMAND ----------

df_silver = df_silver\
                .withColumn(
                    'customer',
                    F.concat_ws("-",F.col("customer_name"), F.coalesce(F.col("city"),F.lit('Unknown')))
                )\
                .withColumn('market', F.lit('India'))\
                .withColumn('platform', F.lit('Sports bar'))\
                .withColumn('channel', F.lit('Aquisition'))\
                .drop(F.col('fixed_city'))
df_silver.display()                

# COMMAND ----------

df_silver.write\
    .format('delta')\
    .option('delta.enableChangeDataFeed','true')\
    .option('mergeSchema', 'true')\
    .mode('overwrite')\
    .saveAsTable(f'{catalog}.{silver_schema}.{data_source}')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from fmcg.silver.customers

# COMMAND ----------

# DBTITLE 1,gold creation
db_silver = spark.sql(f"select * from {catalog}.{silver_schema}.{data_source};")
db_gold = db_silver.select('customer_id','customer_name','city','customer','market','platform','channel')

db_gold.write\
    .format('delta')\
    .option('delta.enableChangeDataFeed','true')\
    .mode('overwrite')\
    .option('mergeSchema','true')\
    .saveAsTable(f'{catalog}.{gold_schema}.sb_dim_{data_source}')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from fmcg.gold.sb_dim_customers

# COMMAND ----------

# DBTITLE 1,gold merge parent-child
target_table_delta = DeltaTable.forName(spark, 'fmcg.gold.dim_customers')
df_child_customers = spark.table('fmcg.gold.sb_dim_customers')\
                        .select(
                            F.col('customer_id').alias('customer_code'),
                            'customer',
                            'market',
                            'platform',
                            'channel'
                        )
target_table_delta.alias('t').merge(
    df_child_customers.alias('s'),
    't.customer_code = s.customer_code'
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()          

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from fmcg.gold.dim_customers
