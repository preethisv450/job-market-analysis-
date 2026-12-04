/*
 * D14 — Skill network with Spark GraphX (Scala).
 *
 * The timeline names GraphX (Scala) as the tool for D14, so this is the
 * GraphX deliverable. src/skill_graph.py computes the same ranking with
 * DataFrame power iteration; running both and getting the same top skills is
 * a cross-check worth one line in the report.
 *
 * Run it in spark-shell, which needs no compilation and is easiest for the
 * demo. Scala does not allow top-level statements, so the call to main is
 * appended rather than living in this file:
 *     { cat src/scala/SkillGraphX.scala;
 *       echo 'SkillGraphX.main(Array("out/jobs_clean","out/results/graphx_pagerank","5"))';
 *     } > /tmp/run_graphx.scala
 *     spark-shell --master "local[*]" -i /tmp/run_graphx.scala
 *
 * Or compile it properly:
 *     mkdir -p target/classes
 *     scalac -classpath "$(find $SPARK_HOME/jars -name '*.jar' | tr '\n' ':')" \
 *            -d target/classes src/scala/SkillGraphX.scala
 *     jar cf target/skillgraph.jar -C target/classes .
 *     spark-submit --class SkillGraphX --master yarn target/skillgraph.jar \
 *            hdfs:///user/hive/warehouse/jobs_clean hdfs:///user/jobmarket/graphx_out
 *
 * Input:  the cleaned Parquet from D5, which has skills as ARRAY<STRING>.
 * Output: skill, degree, pagerank — written as CSV, plus the top 20 printed.
 */

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._

object SkillGraphX {

  def main(args: Array[String]): Unit = {

    val inputPath  = if (args.length > 0) args(0) else "out/jobs_clean"
    val outputPath = if (args.length > 1) args(1) else "out/results/graphx_pagerank"
    val minCount   = if (args.length > 2) args(2).toInt else 5

    val spark = SparkSession.builder()
      .appName("JobMarket-SkillGraphX-D14")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    println(s"Reading cleaned postings from $inputPath")

    // ---------------------------------------------------------------------
    // 1. Postings -> skill arrays. Only postings with more than one skill can
    //    contribute an edge.
    // ---------------------------------------------------------------------
    val postings = spark.read.parquet(inputPath)
      .select($"job_id", $"skills")
      .filter(size($"skills") > 1)

    // Seq, not Array. In Scala 2.13 Array is not IterableOnce, so
    // flatMap(identity) on an RDD[Array[String]] does not compile. Seq keeps
    // .indices, .length and apply(i) working exactly the same below.
    val skillLists: RDD[Seq[String]] = postings.rdd.map { row =>
      // Spark hands back an array column as scala.collection.mutable.ArraySeq,
      // which in Scala 2.13 is NOT scala.collection.immutable.Seq - and plain
      // "Seq" means the immutable one. Asking for Seq[String] here compiles
      // but throws ClassCastException on the first row. Ask for the general
      // collection.Seq and convert to an immutable List.
      row.getAs[scala.collection.Seq[String]]("skills").toList.distinct.sorted
    }
    skillLists.cache()

    val postingCount = skillLists.count()
    println(s"Multi-skill postings: $postingCount")

    // ---------------------------------------------------------------------
    // 2. Vertices. GraphX needs Long ids, so hash each skill name and keep a
    //    lookup table to map back to names at the end. zipWithIndex gives
    //    stable, collision-free ids, which hashing would not.
    // ---------------------------------------------------------------------
    val skillIndex: RDD[(String, Long)] = skillLists
      .flatMap(identity)
      .distinct()
      .zipWithIndex()
    skillIndex.cache()

    val vertices: RDD[(VertexId, String)] = skillIndex.map { case (name, id) => (id, name) }
    val idOfSkill: Map[String, Long] = skillIndex.collect().toMap
    val broadcastIds = spark.sparkContext.broadcast(idOfSkill)

    println(s"Skill nodes: ${idOfSkill.size}")

    // ---------------------------------------------------------------------
    // 3. Edges. Every unordered pair within a posting, counted across the
    //    corpus. a < b keeps each pair once so the undirected degree is right.
    // ---------------------------------------------------------------------
    val pairCounts: RDD[((Long, Long), Int)] = skillLists.flatMap { skills =>
      val ids = broadcastIds.value
      for {
        i <- skills.indices.iterator
        j <- (i + 1) until skills.length
        a <- ids.get(skills(i))
        b <- ids.get(skills(j))
      } yield ((math.min(a, b), math.max(a, b)), 1)
    }.reduceByKey(_ + _).filter(_._2 >= minCount)

    // GraphX PageRank treats edges as directed, so add both directions to get
    // the undirected behaviour we want.
    val edges: RDD[Edge[Double]] = pairCounts.flatMap { case ((a, b), count) =>
      Seq(Edge(a, b, count.toDouble), Edge(b, a, count.toDouble))
    }

    val graph: Graph[String, Double] = Graph(vertices, edges).cache()

    println(s"Graph built: ${graph.numVertices} vertices, ${graph.numEdges} directed edges")

    // ---------------------------------------------------------------------
    // 4. Degree and PageRank.
    // ---------------------------------------------------------------------
    val degrees: VertexRDD[Int] = graph.degrees

    // Undirected degree: each pair was added twice, so halve it.
    val undirectedDegree = degrees.mapValues(d => d / 2)

    // Note for the report: GraphX's built-in pageRank ignores edge weights and
    // spreads rank evenly over out-edges, whereas skill_graph.py weights by
    // co-occurrence count. The two rankings come out close but not identical,
    // and the difference is worth a sentence rather than being hidden.
    val ranks: VertexRDD[Double] = graph.pageRank(0.0001).vertices

    val results = graph.vertices
      .leftOuterJoin(ranks)
      .leftOuterJoin(undirectedDegree)
      .map { case (id, ((name, rankOpt), degreeOpt)) =>
        (name, degreeOpt.getOrElse(0), rankOpt.getOrElse(0.0))
      }
      .toDF("skill", "degree", "pagerank")
      .orderBy(desc("pagerank"))

    println("\n" + "=" * 62)
    println("D14 — MOST CENTRAL SKILLS (GraphX PageRank)")
    println("=" * 62)
    results.show(20, truncate = false)

    // ---------------------------------------------------------------------
    // 5. Connected components, as a structural check: a healthy skill network
    //    is one big component. Many small components usually means the
    //    min-count threshold is too high.
    // ---------------------------------------------------------------------
    val components = graph.connectedComponents().vertices
    val componentSizes = components
      .map { case (_, componentId) => (componentId, 1) }
      .reduceByKey(_ + _)
      .map(_._2)
      .collect()
      .sorted
      .reverse

    println(s"Connected components: ${componentSizes.length}")
    println(s"Largest component holds ${componentSizes.headOption.getOrElse(0)} of " +
            s"${idOfSkill.size} skills")

    // ---------------------------------------------------------------------
    // 6. Triangle count, a simple measure of how tightly skills cluster.
    // ---------------------------------------------------------------------
    val triangles = Graph(vertices, pairCounts.map { case ((a, b), _) => Edge(a, b, 1.0) })
      .convertToCanonicalEdges()
      .triangleCount()
      .vertices

    val topTriangles = graph.vertices
      .leftOuterJoin(triangles)
      .map { case (_, (name, countOpt)) => (name, countOpt.getOrElse(0)) }
      .toDF("skill", "triangles")
      .orderBy(desc("triangles"))

    println("\nSkills in the most tightly connected neighbourhoods:")
    topTriangles.show(10, truncate = false)

    // ---------------------------------------------------------------------
    // 7. Write the ranking out for the dashboard and the report.
    // ---------------------------------------------------------------------
    results.coalesce(1)
      .write.mode("overwrite")
      .option("header", "true")
      .csv(outputPath)

    println(s"\nWrote PageRank ranking to $outputPath")
    println("Compare the top 10 here with out/results/skill_nodes.csv from the " +
            "PySpark job. Expect the same skills near the top in a slightly " +
            "different order, because this job's PageRank is unweighted.")

    spark.stop()
  }
}
