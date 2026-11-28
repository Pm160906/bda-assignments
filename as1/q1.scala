//> using scala 2.13.16
//> using jvm 11
//> using dep org.apache.spark::spark-core:3.5.7

import org.apache.spark.{SparkConf, SparkContext}

// Task 1: Entity class
case class Student(id: Int, name: String, department: String, semester: Int, marks: Int)

object StudentAnalysis {
  def main(args: Array[String]): Unit = {

    val conf = new SparkConf()
      .setAppName("StudentAnalysis")
      .setMaster("local[*]")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")

    val sc = new SparkContext(conf)
    sc.setLogLevel("ERROR")

    // Task 2: Create Student objects and convert to RDD
    val students = List(
      Student(1, "Aarav",  "CSE",   5, 82),
      Student(2, "Riya",   "CSE",   5, 68),
      Student(3, "Karan",  "ECE",   5, 77),
      Student(4, "Sneha",  "ECE",   5, 59),
      Student(5, "Rohan",  "ME",    5, 91),
      Student(6, "Priya",  "ME",    5, 73),
      Student(7, "Aditya", "CSE",   5, 88),
      Student(8, "Meera",  "CIVIL", 5, 65),
      Student(9, "Vikram", "CIVIL", 5, 79),
      Student(10, "Neha",  "ECE",   5, 84)
    )
    val rdd = sc.parallelize(students)

    // Task 3: RDD operations
    println("\nAll students: ")
    rdd.collect().foreach(println)

    println("\nStudents with marks > 75: ")
    rdd.filter(s => s.marks > 75).collect().foreach(println)

    println("\nStudents per department: ")
    val deptCount = rdd.map(s => (s.department, 1)).reduceByKey(_ + _)
    deptCount.collect().foreach(println)

    println("\nAverage marks: ")
    val avg = rdd.map(s => s.marks).sum() / rdd.count()
    println("Average = " + avg)

    println("\nStudent with highest marks: ")
    val top = rdd.reduce((a, b) => if (a.marks > b.marks) a else b)
    println(top)

    // Task 4 & 5: Transformations vs Actions + Lazy evaluation
    println("\nLazy evaluation demo: ")
    val t1 = rdd.filter(s => s.marks > 60)       // transformation (nothing runs)
    val t2 = t1.map(s => (s.name, s.marks))      // transformation (nothing runs)
    println("Transformations defined, but Spark has not executed anything yet.")
    val result = t2.collect()                    // action (now it runs)
    println("Action called, so Spark executed everything now:")
    result.foreach(println)

    // Task 6: DAG / lineage
    println("\nDAG (lineage): ")
    println(t2.toDebugString)

    // Keep the program alive so the UI stays open
    println("\nProgram finished. Spark UI is live at http://localhost:4040")
    println("Take your screenshots, then press Enter here to exit...")
    scala.io.StdIn.readLine()

    sc.stop()
  }
}