import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

object MutualFriendsSpark {
  
  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      println("Usage: MutualFriendsSpark <input_path> <output_path>")
      sys.exit(1)
    }
    
    val conf = new SparkConf()
      .setAppName("Mutual Friends Analysis")
      .setMaster("local[*]")
    
    val sc = new SparkContext(conf)
    
    try {
      val inputPath = args(0)
      val outputPath = args(1)
      
      // Read social network data
      val lines = sc.textFile(inputPath)
      
      // Parse input: Person -> List of Friends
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
      
      // Generate all possible pairs and find mutual friends
      val mutualFriends = friendships.cartesian(friendships)
        .filter { case ((p1, f1), (p2, f2)) => 
          p1 < p2 // Avoid duplicates and self-pairs
        }
        .map { case ((p1, f1), (p2, f2)) =>
          val mutual = f1.intersect(f2) - p1 - p2 // Remove the pair members
          ((p1, p2), mutual)
        }
        .filter { case (_, mutual) => mutual.nonEmpty }
      
      // Format output
      val output = mutualFriends.map { case ((p1, p2), mutual) =>
        s"$p1,$p2\t${mutual.mkString(",")}"
      }
      
      // Save results
      output.saveAsTextFile(outputPath)
      
      println(s"Processing complete. Results saved to $outputPath")
      
    } finally {
      sc.stop()
    }
  }
}
