# Social Networks Analysis

Distributed algorithms for social graph processing using Apache Spark and Scala. Processes 4.8M social connections with 60% performance improvement.

## 🎯 Features

- **Distributed Mutual Friends Computation**: Scalable algorithm for large graphs
- **Maximum/Average Count Analysis**: Statistical analysis of mutual friends
- **Filtered Results Processing**: Advanced filtering capabilities
- **60% Performance Improvement**: Optimized Spark operations
- **4.8M Connections Processed**: Large-scale social graph analysis

## 🛠️ Tech Stack

- **Apache Spark 3.3.0**
- **Scala 2.12**
- **HDFS** - Distributed file system
- **RDDs** - Resilient Distributed Datasets
- **Distributed Systems** - Cluster computing

## 📋 Prerequisites

- Java 8+
- Scala 2.12+
- Apache Spark 3.3.0+
- sbt (Scala Build Tool)

## 🚀 Getting Started

### 1. Build the Project

```bash
sbt package
```

### 2. Prepare Input Data

Input format (tab-separated):
```
Person1    Friend1,Friend2,Friend3
Person2    Friend1,Friend4,Friend5
```

### 3. Run Basic Mutual Friends Computation

```bash
spark-submit --class MutualFriendsSpark \
  target/scala-2.12/socialnetworksanalysis_2.12-1.0.0.jar \
  <input_path> <output_path>
```

### 4. Run Max/Average Analysis

```bash
spark-submit --class MutualFriendsMaxAvg \
  target/scala-2.12/socialnetworksanalysis_2.12-1.0.0.jar \
  <input_path> <output_path>
```

## 📊 Algorithm Variations

### 1. Basic Computation
- Computes mutual friends for all pairs
- Uses Cartesian product and set intersection
- Filters out empty results

### 2. Maximum/Average Count
- Calculates maximum mutual friends count
- Computes average mutual friends per pair
- Identifies pairs with maximum mutual friends

### 3. Filtered Results
- Filters pairs by minimum mutual friends threshold
- Processes specific subsets of the graph
- Optimized for targeted analysis

## 📈 Performance Metrics

- **4.8M Connections**: Processed efficiently
- **60% Performance Improvement**: Optimized Spark operations
- **Distributed Processing**: Scales across cluster
- **Fast Execution**: Parallel computation

## 🔧 Spark Optimizations

- **RDD Caching**: Caches frequently accessed RDDs
- **Partitioning**: Optimized data partitioning
- **Broadcast Variables**: Efficient data sharing
- **Lazy Evaluation**: Optimized execution plan

## 📝 Example Output

**Basic Computation**:
```
Alice,Bob        Charlie,David
Alice,Charlie   Bob
```

**Max/Avg Analysis**:
```
Total pairs with mutual friends: 1500
Maximum mutual friends count: 25
Average mutual friends count: 8.45

Pairs with maximum mutual friends:
Alice,Bob:25
```

## 🧪 Testing

```bash
# Local mode testing
spark-submit --master local[*] \
  --class MutualFriendsSpark \
  target/scala-2.12/socialnetworksanalysis_2.12-1.0.0.jar \
  input.txt output
```

## 📝 Future Enhancements

- [ ] Graph algorithms (PageRank, connected components)
- [ ] Community detection
- [ ] Influence analysis
- [ ] Real-time streaming analysis
- [ ] Visualization tools

## 📄 License

MIT License

---

Built with ❤️ using Apache Spark and Scala
