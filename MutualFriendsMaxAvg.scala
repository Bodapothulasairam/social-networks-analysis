import org.apache.spark.{SparkConf, SparkContext}

object MutualFriendsMaxAvg {
  
  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      println("Usage: MutualFriendsMaxAvg <input_path> <output_path>")
      sys.exit(1)
    }
    
    val conf = new SparkConf()
      .setAppName("Mutual Friends Max/Avg Analysis")
      .setMaster("local[*]")
    
    val sc = new SparkContext(conf)
    
    try {
      val inputPath = args(0)
      val outputPath = args(1)
      
      val lines = sc.textFile(inputPath)
      
      val friendships = lines.map { line =>
        val parts = line.split("\t")
        if (parts.length == 2) {
          val person = parts(0).trim
          val friends = parts(1).split(",").map(_.trim).toSet
          (person, friends)
        } else {
          (null, Set.empty[String])
        }
      }.filter(_._1 != null)
      
      // Find mutual friends with counts
      val mutualFriendsWithCounts = friendships.cartesian(friendships)
        .filter { case ((p1, _), (p2, _)) => p1 < p2 }
        .map { case ((p1, f1), (p2, f2)) =>
          val mutual = f1.intersect(f2) - p1 - p2
          ((p1, p2), mutual.size)
        }
        .filter { case (_, count) => count > 0 }
      
      // Calculate statistics
      val counts = mutualFriendsWithCounts.map(_._2)
      val maxCount = counts.max()
      val avgCount = counts.mean()
      val totalPairs = mutualFriendsWithCounts.count()
      
      // Find pairs with maximum mutual friends
      val maxPairs = mutualFriendsWithCounts
        .filter { case (_, count) => count == maxCount }
        .map { case ((p1, p2), count) => s"$p1,$p2:$count" }
      
      // Prepare output
      val stats = sc.parallelize(Seq(
        s"Total pairs with mutual friends: $totalPairs",
        s"Maximum mutual friends count: $maxCount",
        s"Average mutual friends count: ${avgCount.formatted("%.2f")}",
        "",
        "Pairs with maximum mutual friends:"
      ))
      
      val result = stats.union(maxPairs)
      result.saveAsTextFile(outputPath)
      
      println(s"Analysis complete. Results saved to $outputPath")
      
    } finally {
      sc.stop()
    }
  }
}
