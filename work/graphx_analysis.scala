import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

val SILVER = "s3a://lake/silver/graph"
val OUT    = "s3a://lake/gold/graph_analysis/graphx_metrics"

val v = spark.read.parquet(s"$SILVER/vertices").select("id", "tenant_id", "type")
val e = spark.read.parquet(s"$SILVER/edges").select("src", "dst", "relationship")

// 1) VertexId numérique unique : rang de l'identifiant dans l'ordre alphabétique
val idMap = v.select("id").as[String].rdd.distinct().sortBy(x => x).zipWithIndex().collectAsMap().toMap
val bc    = spark.sparkContext.broadcast(idMap)

val vertices: RDD[(VertexId, (String, String, String))] =
  v.rdd.map(r => (bc.value(r.getString(0)), (r.getString(0), r.getString(1), r.getString(2))))
val edges: RDD[Edge[String]] =
  e.rdd.map(r => Edge(bc.value(r.getString(0)), bc.value(r.getString(1)), r.getString(2)))

val graph = Graph(vertices, edges).cache()
println(s"GraphX global : ${graph.numVertices} sommets, ${graph.numEdges} arêtes")

def time[A](f: => A): (A, Double) = {
  val t0 = System.nanoTime(); val r = f; (r, (System.nanoTime() - t0) / 1e9)
}

// 2) Un sous-graphe par tenant : degrees, connectedComponents, pageRank
val tenants = v.select("tenant_id").distinct().as[String].collect().sorted
val results = scala.collection.mutable.ArrayBuffer[org.apache.spark.sql.DataFrame]()
val timings = scala.collection.mutable.ArrayBuffer[(String, Long, Long, Double, Double, Double)]()

for (t <- tenants) {
  val sub = graph.subgraph(vpred = (vid, a) => a._2 == t).cache()
  sub.vertices.count(); sub.edges.count()          // matérialise le cache avant de chronométrer

  val (dg, tDeg) = time {
    val d = sub.degrees.map(x => (x._1, x._2)).toDF("vid", "degree")
    val i = sub.inDegrees.map(x => (x._1, x._2)).toDF("vid", "in_degree")
    val o = sub.outDegrees.map(x => (x._1, x._2)).toDF("vid", "out_degree")
    val r = d.join(i, Seq("vid"), "full").join(o, Seq("vid"), "full")
    r.cache(); r.count(); r
  }
  val (cc, tCC) = time {
    val c = sub.connectedComponents().vertices.map(x => (x._1, x._2)).toDF("vid", "component")
    c.cache(); c.count(); c
  }
  val (pr, tPR) = time {
    val p = sub.staticPageRank(20, 0.15).vertices.map(x => (x._1, x._2)).toDF("vid", "pagerank")
    p.cache(); p.count(); p
  }

  val base = sub.vertices.map { case (vid, (id, tn, tp)) => (vid, id, tn, tp) }
                         .toDF("vid", "id", "tenant_id", "type")
  results += base.join(dg, Seq("vid"), "left").join(cc, Seq("vid"), "left").join(pr, Seq("vid"), "left")
                 .na.fill(0, Seq("degree", "in_degree", "out_degree"))
  timings += ((t, sub.numVertices, sub.numEdges, tDeg, tCC, tPR))
  println(f"$t : ${sub.numVertices}%5d sommets ${sub.numEdges}%5d arêtes | degrees $tDeg%.2f s | CC $tCC%.2f s | PageRank $tPR%.2f s")
}

// 3) Écriture Parquet, séparée par tenant
val all = results.reduce(_ union _)
all.write.mode("overwrite").partitionBy("tenant_id").parquet(OUT)
timings.toSeq.toDF("tenant_id", "nb_sommets", "nb_aretes", "t_degrees_s", "t_cc_s", "t_pagerank_s")
       .write.mode("overwrite").parquet(OUT + "_timings")

all.groupBy("tenant_id").agg(countDistinct("component").as("nb_composantes"), max("degree").as("degre_max"))
   .orderBy("tenant_id").show(20, false)
all.orderBy(desc("pagerank")).select("tenant_id", "id", "type", "degree", "pagerank").show(8, false)
System.exit(0)
