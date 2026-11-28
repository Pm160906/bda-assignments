//> using scala 2.13.16
//> using jvm 11
//> using dep org.apache.spark::spark-sql:3.5.7

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object salesAnalysis {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("SalesAnalysis")
      .master("local[*]")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // Task 2: Load CSV into a DataFrame
    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("sales.csv")

    // Task 3: Schema
    println("\nSchema: ")
    df.printSchema()
    df.show()

    // Missing values (null count per column)
    println("\nMissing values per column: ")
    df.select(df.columns.map(c => count(when(col(c).isNull, c)).alias(c)): _*).show()

    // Invalid values (quantity or price <= 0)
    println("\nInvalid values: ")
    df.filter(col("QuantitySold") <= 0 || col("UnitPrice") <= 0).show()

    // Clean data: remove missing and invalid rows
    val clean = df.na.drop()
      .filter(col("QuantitySold") > 0 && col("UnitPrice") > 0)
      .withColumn("QuantitySold", col("QuantitySold").cast("int"))
      .withColumn("UnitPrice", col("UnitPrice").cast("double"))

    // Total sales amount per transaction
    println("\nTotal amount per transaction: ")
    val sales = clean.withColumn("TotalAmount", col("QuantitySold") * col("UnitPrice"))
    sales.select("TransactionID", "ProductName", "TotalAmount").show()

    // Revenue by category
    println("\nRevenue by category: ")
    sales.groupBy("Category")
      .agg(sum("TotalAmount").alias("Revenue"))
      .orderBy(desc("Revenue")).show()

    // Top 5 best-selling products (by quantity sold)
    println("\nTop 5 best-selling products: ")
    sales.groupBy("ProductName")
      .agg(sum("QuantitySold").alias("TotalQuantity"))
      .orderBy(desc("TotalQuantity")).limit(5).show()

    // Location-wise revenue
    println("\nRevenue by location: ")
    sales.groupBy("StoreLocation")
      .agg(sum("TotalAmount").alias("Revenue"))
      .orderBy(desc("Revenue")).show()

    // Transactions above Rs. 10,000
    println("\nTransactions with amount > 10000: ")
    sales.filter(col("TotalAmount") > 10000)
      .select("TransactionID", "ProductName", "TotalAmount").show()

    // Task 5: Same "revenue by category" using RDD (for comparison)
    println("\nRevenue by category using RDD: ")
    sales.rdd
      .map(r => (r.getAs[String]("Category"), r.getAs[Int]("QuantitySold") * r.getAs[Double]("UnitPrice")))
      .reduceByKey(_ + _)
      .collect().foreach(println)

    // Task 7: Lazy evaluation
    println("\nLazy evaluation: ")
    val query = sales.filter(col("TotalAmount") > 10000).select("ProductName", "TotalAmount")
    println("Query defined, but nothing has executed yet.")
    query.show()   // action: runs now

    // Task 6 & 7: Execution plan (shows Spark's optimization)
    println("\nExecution plan: ")
    query.explain(true)

    println("\nSpark UI is live at http://localhost:4040")
    println("press Enter here to exit...")
    scala.io.StdIn.readLine()

    spark.stop()
  }
}