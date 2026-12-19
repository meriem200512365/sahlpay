// GraphXAnalysis.scala : analyse GraphX du graphe des transferts SahlPay
// Lancement : voir README (spark-shell ... -i GraphXAnalysis.scala)
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import spark.implicits._

val BASE = "s3a://lake/gold/graph_input/"
val OUT  = "s3a://lake/gold/graph_analysis/_graphx/"

def timed[T](label: String)(f: => T): (T, Double) = {
  val t0 = System.nanoTime()
  val r = f
  val s = (System.nanoTime() - t0) / 1e9
  println(f"[temps] $label%-32s $s%.2f s")
  (r, s)
}

println(s"Spark ${spark.version} | Scala ${scala.util.Properties.versionNumberString} | Java ${System.getProperty("java.version")}")

val vDF = spark.read.parquet(BASE + "vertices/")
val eDF = spark.read.parquet(BASE + "edges/")

// 1. VertexId numerique unique et stable : rang de l'identifiant (ordre alphabetique) parmi les wallets
val dict = (vDF.filter($"type" === "wallet").select("id").orderBy("id")
  .rdd.map(_.getString(0)).zipWithIndex().toDF("id", "vid")).cache()
println(s"Wallets : ${dict.count()}")

val srcDict = dict.withColumnRenamed("id", "src").withColumnRenamed("vid", "srcId")
val dstDict = dict.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dstId")
val trDF = (eDF.filter($"relationship" === "TRANSFERS_TO")
  .join(srcDict, Seq("src"))
  .join(dstDict, Seq("dst")))

// 2. Graph(verticesRDD, edgesRDD) : attribut de sommet = identifiant metier, attribut d'arete = nb_tx
val vertices: RDD[(VertexId, String)] = dict.rdd.map(r => (r.getLong(1), r.getString(0)))
val edges: RDD[Edge[Long]] = (trDF.select("srcId", "dstId", "nb_tx").rdd
  .map(r => Edge(r.getLong(0), r.getLong(1), r.getLong(2))))

val graph = Graph(vertices, edges).cache()
println(s"Graphe des transferts : ${graph.numVertices} sommets, ${graph.numEdges} aretes")

// 3. Degres
val (degTuple, tDeg) = timed("degrees (in, out, total)") {
  val i = graph.inDegrees.cache(); val o = graph.outDegrees.cache(); val d = graph.degrees.cache()
  i.count(); o.count(); d.count()
  (i, o, d)
}
val (inDeg, outDeg, deg) = degTuple

// 4. Composantes connexes : graphe complet, puis relations recurrentes (>= 2 transferts)
val (ccFull, tCcFull) = timed("connectedComponents (tous)") {
  val c = graph.connectedComponents().vertices.cache(); c.count(); c
}
val gRec = graph.subgraph(epred = t => t.attr >= 2L)
val (ccRec, tCcRec) = timed("connectedComponents (>= 2 tx)") {
  val c = gRec.connectedComponents().vertices.cache(); c.count(); c
}

// 5. PageRank
val (pr, tPr) = timed("pageRank (tol = 1e-4)") {
  val p = graph.pageRank(0.0001).vertices.cache(); p.count(); p
}

// 6. Mise en forme et export Parquet
val dIn  = inDeg.join(vertices).map { case (_, (d, id)) => (id, d) }.toDF("id", "gx_in")
val dOut = outDeg.join(vertices).map { case (_, (d, id)) => (id, d) }.toDF("id", "gx_out")
val dTot = deg.join(vertices).map { case (_, (d, id)) => (id, d) }.toDF("id", "gx_degree")
val gxDeg = (dict.select("id")
  .join(dIn, Seq("id"), "left").join(dOut, Seq("id"), "left").join(dTot, Seq("id"), "left")
  .na.fill(0))

val compSize = ccRec.map { case (_, c) => (c, 1L) }.reduceByKey(_ + _)
val compDF = (ccRec.map { case (vid, c) => (c, vid) }.join(compSize)
  .map { case (c, (vid, n)) => (vid, (c, n)) }.join(vertices)
  .map { case (_, ((c, n), id)) => (id, c, n) }.toDF("id", "gx_component", "gx_comp_size"))

val prDF = pr.join(vertices).map { case (_, (r, id)) => (id, r) }.toDF("id", "gx_pagerank")

gxDeg.coalesce(1).write.mode("overwrite").parquet(OUT + "degrees/")
compDF.coalesce(1).write.mode("overwrite").parquet(OUT + "components_recurrent/")
prDF.coalesce(1).write.mode("overwrite").parquet(OUT + "pagerank/")
Seq(("degrees", tDeg), ("connectedComponents_all", tCcFull), ("connectedComponents_rec", tCcRec), ("pageRank", tPr))
  .toDF("operation", "seconds").coalesce(1).write.mode("overwrite").parquet(OUT + "timings/")

// 7. Resultats lisibles
println("=== Top 5 du degre entrant ===")
gxDeg.orderBy($"gx_in".desc).show(5, false)
println("=== Composantes (aretes >= 2 transferts) de taille >= 3 ===")
compDF.filter($"gx_comp_size" >= 3).select("gx_component", "gx_comp_size").distinct()
  .orderBy($"gx_comp_size".desc).show(10, false)
val sizesAll = ccFull.map { case (_, c) => (c, 1L) }.reduceByKey(_ + _).map(_._2)
println(s"=== Graphe complet des transferts : ${sizesAll.count()} composantes, la plus grande a ${sizesAll.max()} sommets ===")
println("=== Top 5 PageRank ===")
prDF.orderBy($"gx_pagerank".desc).show(5, false)

sys.exit(0)
