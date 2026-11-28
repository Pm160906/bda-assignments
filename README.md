## BDA Assignments
Big Data Analytics assignments implemented in Scala using Apache Spark 3.5.7.

### Structure

| Folder | Topic | Files |
|---|---|---|
| `as1` | Student performance analysis using RDDs | `q1.scala`, `students.csv`, `theory.txt` |
| `as2` | Sales data analysis using DataFrames | `q2.scala`, `sales.csv`, `theory.txt` |
| `as3` | Diabetes prediction using Spark MLlib | `q3.scala`, `diabetes.csv`, `theory.txt` |

### Requirements
- [scala-cli](https://scala-cli.virtuslab.org/)
- Internet connection on first run (Java 11 and Spark are downloaded automatically)

### How to run
Open a terminal inside the assignment folder and run its file:

```
cd as1
scala-cli run q1.scala
```

Use `q2.scala` in `as2` and `q3.scala` in `as3`. Each program reads its CSV file from the same folder, and the Spark UI is available at `http://localhost:4040` while the program waits for Enter at the end.

### Dataset sources
- **as1:** Student records created in code (`students.csv` included for reference)
- **as2:** Sales records created manually (`sales.csv`)
- **as3:** [Pima Indians Diabetes Dataset](https://raw.githubusercontent.com/jbrownlee/Datasets/master/pima-indians-diabetes.data.csv)
