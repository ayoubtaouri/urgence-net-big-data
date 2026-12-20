// Exécuter avec spark-shell -i /workspace/scripts/graphx.scala.
// GraphX Apache Spark 3.5.3 / Scala 2.12 ; mêmes sous-graphes que GraphFrames.
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

try {
  sc.setLogLevel("WARN")
  val root = "s3a://lake/gold/graph_analysis"
  val groups = Seq("GHT-Atlantique", "GHT-Nord", "GHT-Sud")
  // F-001 -> 1L, ..., F-040 -> 40L : bijection stable pour les établissements.
  def numeric(s: String): Long = s.stripPrefix("F-").toLong
  var jsonMetrics = Seq.empty[String]
  for (group <- groups) {
    val base = s"$root/groups/$group"
    val facilities = spark.read.parquet(s"$base/facilities")
    val weighted = spark.read.parquet(s"$base/weighted_edges")
    val events = spark.read.parquet(s"$base/transfer_events")
    val vertexRDD: RDD[(VertexId,String)] = facilities.select("id").rdd.map(r => (numeric(r.getString(0)),r.getString(0)))
    val edgeRDD: RDD[Edge[Long]] = weighted.select("src","dst","weight").rdd.map(r => Edge(numeric(r.getString(0)),numeric(r.getString(1)),r.getLong(2)))
    val graph = Graph(vertexRDD,edgeRDD).cache()
    graph.vertices.count(); graph.edges.count()
    val start = System.nanoTime()
    // GraphX.degrees compte les liens pondérés distincts. Pour comparer aux
    // degrés événementiels GraphFrames, utiliser aussi le multigraphe identique.
    val multiedges = events.select("src","dst").rdd.map(r => Edge(numeric(r.getString(0)),numeric(r.getString(1)),1L))
    val multi = Graph(vertexRDD,multiedges).cache()
    val deg = multi.degrees.collect().toMap
    val in = multi.inDegrees.collect().toMap
    val out = multi.outDegrees.collect().toMap
    val elapsed = (System.nanoTime()-start)/1e9
    val cc = graph.connectedComponents().vertices.collect().toMap
    val distinctDegree = graph.degrees.collect().toMap
    // L'algorithme natif pageRank normalise le nombre de voisins et ignore les
    // attributs poids. On le publie explicitement comme PageRank non pondéré.
    val standardPR = graph.pageRank(0.0001).vertices.collect().toMap
    // PageRank pondéré avec GraphX.aggregateMessages : force sortante = somme poids.
    val n = vertexRDD.count().toDouble
    val strengths = graph.aggregateMessages[Double](ctx => ctx.sendToSrc(ctx.attr.toDouble),_+_)
    val strengthGraph = graph.outerJoinVertices(strengths)((id,name,s)=>(1.0/n,s.getOrElse(0.0))).cache()
    var ranks = strengthGraph
    var iteration = 0
    var delta = 1.0
    while (iteration < 100 && delta > 1e-9) {
      val dangling = ranks.vertices.filter(_._2._2==0).map(_._2._1).sum()
      val messages = ranks.aggregateMessages[Double](ctx => {
        if (ctx.srcAttr._2>0) ctx.sendToDst(ctx.srcAttr._1 * ctx.attr.toDouble/ctx.srcAttr._2)
      },_+_)
      val next = ranks.outerJoinVertices(messages)((id,attr,msg) =>
        ((1.0-0.85)/n + 0.85*(msg.getOrElse(0.0)+dangling/n),attr._2)).cache()
      delta = ranks.vertices.join(next.vertices).map { case(_, (a,b)) => math.abs(a._1-b._1) }.sum()
      if (iteration>0) ranks.vertices.unpersist(false)
      ranks=next
      iteration+=1
    }
    val weightedPR = ranks.vertices.mapValues(_._1).collect().toMap
    import spark.implicits._
    val metrics = vertexRDD.collect().map { case (id,name) =>
      (name,id,group,in.getOrElse(id,0),out.getOrElse(id,0),deg.getOrElse(id,0),
       distinctDegree.getOrElse(id,0),cc(id),standardPR(id),weightedPR(id))
    }.toSeq.toDF("id","vertex_id","hospital_group","inDegree","outDegree","degree",
                 "distinct_link_degree","component","pagerank_unweighted_graphx","pagerank_weighted")
    metrics.write.mode("overwrite").parquet(s"$base/graphx_metrics")
    println(s"=== GRAPHX $group ===")
    metrics.orderBy(desc("pagerank_weighted")).show(40,false)
    val gf = spark.read.parquet(s"$base/graphframes_degrees").select($"id",$"degree".as("gf_degree"),$"inDegree".as("gf_in"),$"outDegree".as("gf_out"))
    val comparison = metrics.join(gf,"id").withColumn("equal",($"degree"===$"gf_degree") && ($"inDegree"===$"gf_in") && ($"outDegree"===$"gf_out"))
    comparison.write.mode("overwrite").parquet(s"$base/comparison")
    comparison.select("id","degree","gf_degree","equal").show(40,false)
    require(comparison.filter(!$"equal").count()==0,"Degrés GraphX/GraphFrames différents")
    require(math.abs(weightedPR.values.sum-1.0)<1e-6,"PageRank pondéré non normalisé")
    jsonMetrics :+= s"""{"hospital_group":"$group","graphx_degrees_seconds":$elapsed,"weighted_pagerank_iterations":$iteration,"weighted_pagerank_sum":${weightedPR.values.sum},"degree_mismatches":0}"""
    graph.unpersist(false);multi.unpersist(false);ranks.unpersist(false)
  }
  Files.write(Paths.get("/workspace/preuves/graphx_validation.json"),jsonMetrics.mkString("[",",", "]").getBytes(StandardCharsets.UTF_8))
  println("GRAPHX TERMINE : comparaisons de degrés validées.")
  spark.stop()
  System.exit(0)
} catch {
  case error: Throwable => error.printStackTrace();System.exit(1)
}
