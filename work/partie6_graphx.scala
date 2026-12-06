// =====================================================================
// Partie 6 - GraphX (Scala) : degrés, composantes connexes et PageRank
// sur le graphe des transferts (compte -> compte) de SahlPay
// Lancement : docker exec -it jupyter bash /home/work/run_graphx.sh
// =====================================================================
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

// J'entoure tout le code d'un bloc { } : spark-shell lit ainsi le script en une seule fois
// (sinon il exécute ligne par ligne et les lignes qui commencent par "." posent problème)
{

val MODEL  = "s3a://lake/gold/graph_model"
val GRAPHX = "s3a://lake/gold/graphx"

// --- 1. Je lis les sommets et les arêtes exportés par le notebook PySpark ---
val vertices = spark.read.parquet(s"$MODEL/vertices")   // id, type, label
val edges    = spark.read.parquet(s"$MODEL/edges")      // src, dst, relationship, nb_tx, montant_total

// --- 2. J'associe à chaque sommet un VertexId numérique unique (Long) ---
//     (GraphX n'accepte pas les identifiants texte comme "W-10233")
val idMap = vertices.select("id", "type").orderBy("id").rdd
  .zipWithIndex()
  .map { case (row, idx) => (row.getString(0), row.getString(1), idx) }
  .toDF("id", "type", "vid")
  .cache()

// --- 3. Je garde le sous-graphe des transferts : sommets "wallet" + arêtes TRANSFERS_TO ---
val tr = edges.filter($"relationship" === "TRANSFERS_TO")
  .join(idMap.select($"id".as("src"), $"vid".as("src_vid")), "src")
  .join(idMap.select($"id".as("dst"), $"vid".as("dst_vid")), "dst")

val verticesRDD: RDD[(VertexId, String)] = idMap.filter($"type" === "wallet").rdd
  .map(r => (r.getAs[Long]("vid"), r.getAs[String]("id")))
val edgesRDD: RDD[Edge[Long]] = tr.rdd
  .map(r => Edge(r.getAs[Long]("src_vid"), r.getAs[Long]("dst_vid"), r.getAs[Long]("nb_tx")))

// --- 4. Je construis le graphe GraphX ---
val graph: Graph[String, Long] = Graph(verticesRDD, edgesRDD).cache()
println(s"Sommets (comptes) : ${graph.numVertices} | Arêtes (transferts) : ${graph.numEdges}")

// --- 5. Degrés entrants et sortants (+ temps d'exécution) ---
var t0 = System.nanoTime()
val inDeg  = graph.inDegrees.toDF("vid", "in_gx")
val outDeg = graph.outDegrees.toDF("vid", "out_gx")
val degrees = inDeg.join(outDeg, Seq("vid"), "full_outer").na.fill(0)
  .join(idMap.select("vid", "id"), "vid")
  .select("id", "in_gx", "out_gx")
degrees.write.mode("overwrite").parquet(s"$GRAPHX/degrees")
println(f"Degrés GraphX : ${(System.nanoTime() - t0) / 1e9}%.1f s")
degrees.orderBy(desc("in_gx")).show(5, false)

// --- 6. Composantes connexes (le sens des arêtes est ignoré) ---
t0 = System.nanoTime()
val cc = graph.connectedComponents().vertices.toDF("vid", "component")
val tailles = cc.groupBy("component").count().withColumnRenamed("count", "taille_composante")
val components = cc.join(tailles, "component")
  .join(idMap.select("vid", "id"), "vid")
  .select("id", "component", "taille_composante")
components.write.mode("overwrite").parquet(s"$GRAPHX/components")
println(f"Composantes connexes GraphX : ${(System.nanoTime() - t0) / 1e9}%.1f s")
tailles.groupBy("taille_composante").count().orderBy(desc("taille_composante")).show(10, false)

// --- 7. PageRank (tolérance 0.0001) : centralité des comptes dans le réseau de transferts ---
t0 = System.nanoTime()
val pr = graph.staticPageRank(10).vertices.toDF("vid", "pagerank")
  .join(idMap.select("vid", "id"), "vid")
  .select("id", "pagerank")
pr.write.mode("overwrite").parquet(s"$GRAPHX/pagerank")
println(f"PageRank GraphX : ${(System.nanoTime() - t0) / 1e9}%.1f s")
pr.orderBy(desc("pagerank")).show(10, false)

println("Résultats écrits dans " + GRAPHX)
System.exit(0)
}
