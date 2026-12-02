# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,pyspark
df=spark.table("workspace.default.employee_details_large_csv")

# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC     
# MAGIC

# COMMAND ----------

data=[
  (1,"John",25,"IT","Software Engineer",50000,3,"New York"),
  (2,"Jane",30,"HR","Manager",60000,5,"Chicago"),
  (3,"Bob",35,"IT","Senior Engineer",70000,7,"New York"),
  (4,"Alice",40,"Finance","Analyst",55000,4,"Chicago"),
  (5,"Mike",45,"IT","Lead Engineer",80000,9,"New York"),
  (6,"Sara",50,"HR","Director",90000,11,"Chicago")
]

columns=["Emp_ID","Name","Age","Department","Designation","Salary","Experience_Years","Location"]
df=spark.createDataFrame(data,columns)

# COMMAND ----------

display(df)

# COMMAND ----------

df.write.mode("overwrite").saveAsTable("workspace.default.employee_details_large_json")

# COMMAND ----------

df=spark.table("workspace.default.employee_details_large_json")

# COMMAND ----------

display(df)

# COMMAND ----------

df.show()

# COMMAND ----------

df.collect()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.withColumn("bonus",df.Salary*0.2).display()

# COMMAND ----------

df.filter(df.Salary>50000).display()

# COMMAND ----------

df.filter(df.Name=="Bob").display()

# COMMAND ----------

df.sort(df.Salary.desc()).display()

# COMMAND ----------

df1=spark.table("workspace.default.employee_details_large_csv")


# COMMAND ----------

display(df1)

# COMMAND ----------

df1.select("Name","Age").display()


# COMMAND ----------

df1.groupBy("Department").count().display()

# COMMAND ----------

df1.groupBy("Department").sum("Salary").display()

# COMMAND ----------

df1.groupBy("Department").max("Salary").display()

# COMMAND ----------

df1.groupBy("Department").avg("Salary").display()

# COMMAND ----------

df2=spark.table("workspace.default.employee_details_large_csv")
df2.printSchema()
display(df2)


df3=spark.table("workspace.default.employee_details_with_duplicates")
df3.printSchema()
display(df3)

# COMMAND ----------

df2.join(df3,df2.Emp_ID==df3.Emp_ID,"inner").display()


# COMMAND ----------

df2.join(df3,df2.Emp_ID==df3.Emp_ID,"left").display()

# COMMAND ----------

df2.join(df3,df2.Emp_ID==df3.Emp_ID,"fullouter").display()


# COMMAND ----------

df2.union(df3).show()

# COMMAND ----------

# DBTITLE 1,Real-Time Data Tasks Header
# MAGIC %md
# MAGIC # Real-Time Data Tasks
# MAGIC Performs enrichment, aggregation, and analysis on `workspace.default.employee_details_large_csv`.

# COMMAND ----------

# DBTITLE 1,Task 1: Enriched Employee Data
from pyspark.sql.functions import col, round as _round, when, desc, avg, sum as _sum, max as _max, min as _min, count

df = spark.table("workspace.default.employee_details_large_csv")

df_enriched = (df
    .withColumn("Bonus", _round(col("Salary") * 0.20, 2))
    .withColumn("Tax", _round(col("Salary") * 0.10, 2))
    .withColumn("Net_Salary", _round(col("Salary") + col("Bonus") - col("Tax"), 2))
    .withColumn("Performance_Tier",
        when(col("Experience_Years") >= 7, "Senior")
        .when(col("Experience_Years") >= 4, "Mid")
        .otherwise("Junior"))
)
display(df_enriched)

# COMMAND ----------

# DBTITLE 1,Task 2: Department Salary Analysis
dept_stats = (df.groupBy("Department")
    .agg(
        count("*").alias("Headcount"),
        _round(avg("Salary"), 2).alias("Avg_Salary"),
        _max("Salary").alias("Max_Salary"),
        _min("Salary").alias("Min_Salary"),
        _sum("Salary").alias("Total_Payroll"),
        _round(avg("Experience_Years"), 1).alias("Avg_Experience"),
    )
    .orderBy(desc("Total_Payroll"))
)
display(dept_stats)

# COMMAND ----------

# DBTITLE 1,Task 3: Top 3 Highest-Paid
top_earners = df.orderBy(desc("Salary")).limit(3)
display(top_earners)

# COMMAND ----------

# DBTITLE 1,Task 4: Location Headcount & Payroll
loc_stats = (df.groupBy("Location")
    .agg(count("*").alias("Headcount"), _sum("Salary").alias("Total_Payroll"))
    .orderBy(desc("Total_Payroll"))
)
display(loc_stats)

# COMMAND ----------

spark.sql("DESCRIBE HISTORY workspace.default.employee_details_large_csv").display()

# COMMAND ----------

# Load and preview the main table (limited to avoid dumping all rows)
df_main = spark.table("workspace.default.employee_details_large_csv")
print(f"Row count: {df_main.count()}")
df_main.printSchema()
display(df_main.limit(10))

# Create the volume if it doesn't exist, then write the table into it as CSV
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.employee_volume")

df_main.write.mode("overwrite") \
    .option("header", True) \
    .csv("/Volumes/workspace/default/employee_volume/employee_details_large_csv")

print("Written to volume: /Volumes/workspace/default/employee_volume/employee_details_large_csv")

# COMMAND ----------

from pyspark.sql.functions import col

df_main.filter(col("Department") == "IT").display()

# COMMAND ----------

spark.sql("""
    UPDATE workspace.default.employee_details_large_csv
    SET Name = 'boss'
    WHERE lower(Name) IN ('surya', 'anil', 'kishore')
""")

df_main = spark.table("workspace.default.employee_details_large_csv")
display(df_main)



# COMMAND ----------

df_main = spark.table("workspace.default.employee_details_large_csv")
df_main.filter(col("Name") == "boss").display()

# COMMAND ----------

history = spark.sql("DESCRIBE HISTORY workspace.default.employee_details_large_csv")

# Find the version of the UPDATE that set names to 'boss', then restore to the version just before it
update_version = history.filter("operation = 'UPDATE'").selectExpr("max(version)").collect()[0][0]
prev_version = update_version - 1

print(f"Restoring to version {prev_version} (before UPDATE at version {update_version})")
spark.sql(f"RESTORE TABLE workspace.default.employee_details_large_csv TO VERSION AS OF {prev_version}")
spark.table("workspace.default.employee_details_large_csv").display()


# COMMAND ----------

from pyspark.sql.functions import when, col

df_main = spark.table("workspace.default.employee_details_large_csv")
df_main = df_main.withColumn("Name", when(col("Name") == "surya", "chandra").otherwise(col("Name")))
display(df_main.filter(col("Name") == "chandra"))