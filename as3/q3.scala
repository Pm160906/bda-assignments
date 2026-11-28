//> using scala 2.13.16
//> using jvm 11
//> using dep org.apache.spark::spark-mllib:3.5.7

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{Imputer, VectorAssembler, StandardScaler}
import org.apache.spark.ml.classification.{LogisticRegression, DecisionTreeClassifier, RandomForestClassifier}
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator

object diabetesPred{
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("DiabetesPrediction")
      .master("local[*]")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    import spark.implicits._

    // Task 2: Load dataset into a DataFrame
    val cols = Array("Pregnancies", "Glucose", "BloodPressure", "SkinThickness",
      "Insulin", "BMI", "DiabetesPedigree", "Age", "Outcome")
    val raw = spark.read.option("inferSchema", "true").csv("diabetes.csv").toDF(cols: _*)
    val df = raw.select(cols.map(c => col(c).cast("double")): _*)

    println("\nSchema and sample: ")
    df.printSchema()
    df.show(5)

    // Task 3: Missing / invalid values (0 is invalid in these columns)
    val zeroCols = Array("Glucose", "BloodPressure", "SkinThickness", "Insulin", "BMI")
    println("Count of invalid (zero) values per column: ")
    df.select(zeroCols.map(c => count(when(col(c) === 0, c)).alias(c)): _*).show()

    println("Target class distribution (Outcome): ")
    df.groupBy("Outcome").count().show()

    // Task 4: Pipeline stages
    // Handle invalid values: replace 0 with the column mean
    val imputer = new Imputer()
      .setInputCols(zeroCols)
      .setOutputCols(zeroCols.map(_ + "_imp"))
      .setMissingValue(0.0)
      .setStrategy("mean")

    // Input features -> one vector
    val featureCols = Array("Pregnancies", "DiabetesPedigree", "Age") ++ zeroCols.map(_ + "_imp")
    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("rawFeatures")

    // Feature scaling
    val scaler = new StandardScaler()
      .setInputCol("rawFeatures")
      .setOutputCol("features")

    // Task 5: Three classifiers
    val lr = new LogisticRegression().setLabelCol("Outcome").setFeaturesCol("features")
    val dt = new DecisionTreeClassifier().setLabelCol("Outcome").setFeaturesCol("features")
    val rf = new RandomForestClassifier().setLabelCol("Outcome").setFeaturesCol("features")

    val models = Seq(("Logistic Regression", lr), ("Decision Tree", dt), ("Random Forest", rf))

    // Task 6: Train/test split
    val Array(train, test) = df.randomSplit(Array(0.8, 0.2), seed = 42)
    println("Train rows: " + train.count() + ", Test rows: " + test.count())

    // Task 7 & 8: Train and evaluate each model
    val evaluator = new MulticlassClassificationEvaluator()
      .setLabelCol("Outcome").setPredictionCol("prediction")

    println("\nPerformance comparison: ")
    println("Model                | Accuracy | Precision | Recall | F1")

    var bestName = ""
    var bestAcc = 0.0
    var bestModel: org.apache.spark.ml.PipelineModel = null

    for ((name, algo) <- models) {
      val pipeline = new Pipeline().setStages(Array(imputer, assembler, scaler, algo))
      val model = pipeline.fit(train)
      val pred = model.transform(test)

      val acc  = evaluator.setMetricName("accuracy").evaluate(pred)
      val prec = evaluator.setMetricName("weightedPrecision").evaluate(pred)
      val rec  = evaluator.setMetricName("weightedRecall").evaluate(pred)
      val f1   = evaluator.setMetricName("f1").evaluate(pred)

      println(f"$name%-20s | $acc%.4f   | $prec%.4f    | $rec%.4f | $f1%.4f")

      if (acc > bestAcc) { bestAcc = acc; bestName = name; bestModel = model }
    }

    // Task 9: Best model
    println("\nBest model: " + bestName + " (accuracy = " + f"$bestAcc%.4f" + ")")

    // Task 10: Predict for new patients
    val newPatients = Seq(
      (2.0, 120.0, 70.0, 25.0, 80.0, 28.5, 0.35, 30.0),
      (8.0, 183.0, 64.0, 30.0, 150.0, 33.6, 0.67, 55.0),
      (1.0, 85.0, 66.0, 29.0, 70.0, 26.6, 0.35, 25.0)
    ).toDF("Pregnancies", "Glucose", "BloodPressure", "SkinThickness",
           "Insulin", "BMI", "DiabetesPedigree", "Age")

    println("\nPredictions for new patients (1 = diabetic, 0 = not diabetic): ")
    bestModel.transform(newPatients)
      .select("Pregnancies", "Glucose", "BMI", "Age", "prediction")
      .show()

    println("Spark UI is live at http://localhost:4040")
    println("Press Enter here to exit...")
    scala.io.StdIn.readLine()
    spark.stop()
  }
}