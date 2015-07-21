# Scala API

Magellan is hosted on [Spark Packages](http://spark-packages.org/package/harsha2010/magellan)

When launching the Spark Shell, Magellan can be included like any other spark package using the --packages option:

	> $SPARK_HOME/bin/spark-shell --packages harsha2010:magellan:1.0.1-s_2.10

A few common packages you might want to import within Magellan
	
	import magellan.{Point, Polygon}
	import org.apache.spark.sql.magellan.dsl.expressions._
	import org.apache.spark.sql.types._

## Data Structures

### Point

	val points = sc.parallelize(Seq(
	    (-1.0, -1.0),
	    (-1.0, 1.0),
	    (1.0, -1.0)))
	  .toDF("x", "y")
	  .select(point('x, 'y).as("point"))
	
	points.show()
	
	+-----------------+
	|            point|
	+-----------------+
	|Point(-1.0, -1.0)|
	| Point(-1.0, 1.0)|
	| Point(1.0, -1.0)|
	+-----------------+
	
### Polygon

	case class PolygonWrapper(polygon: Polygon)
	
	val square = Array(
	  new Point(1.0, 1.0),
	  new Point(1.0, -1.0),
	  new Point(-1.0, -1.0),
	  new Point(-1.0, 1.0),
	  new Point(1.0, 1.0))

	val rect = Array(
	  new Point(0.0, 0.0),
	  new Point(2.0, 0.0),
	  new Point(2.0, 1.0),
	  new Point(0.0, 1.0),
	  new Point(0.0, 0.0))
	
	val polygons = sc.parallelize(Seq(
	  PolygonWrapper(new Polygon(Array(0), square)),
	  PolygonWrapper(new Polygon(Array(0), rect))
	)).toDF()
	
	polygons.show()
	
	+--------------------+
	|             polygon|
	+--------------------+
	|Polygon(5, Vector...|
	|Polygon(5, Vector...|
	+--------------------+

## Predicates

### within

	polygons.select(point(0.5, 0.5).within('polygon)).collect()
	> Array[org.apache.spark.sql.Row] = Array([true], [true])

	polygons.select(point(0.5, 0.0).within('polygon)).collect()
	> Array[org.apache.spark.sql.Row] = Array([true], [false])

### intersects

	points.join(polygons).where($"point" intersects $"polygon").show()
	
	+-----------------+--------------------+
	|            point|             polygon|
	+-----------------+--------------------+
	|Point(-1.0, -1.0)|Polygon(5, Vector...|
	| Point(-1.0, 1.0)|Polygon(5, Vector...|
	| Point(1.0, -1.0)|Polygon(5, Vector...|
	+-----------------+--------------------+