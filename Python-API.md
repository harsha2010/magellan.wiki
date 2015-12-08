# Python API

Magellan is hosted on [Spark Packages](http://spark-packages.org/package/harsha2010/magellan).

When launching the Spark Shell, Magellan can be included like any other spark package using the `--packages` option:

	> $SPARK_HOME/bin/pyspark --packages harsha2010:magellan:1.0.1-s_2.10

For this example, you may want to import the following:
	
	from magellan.types import Point, Polygon
	from pyspark.sql import Row, SQLContext

## Data Structures

### Point

	PointRecord = Row("id", "point")

	points = sc.parallelize([
	  (0, Point(-1.0, -1.0)),
	  (1, Point(-1.0, 1.0)),
	  (2, Point(1.0, -1.0))])\
	.map(lambda x: PointRecord(*x))\
	.toDF()

	points.show()
	
	+--+-------------+
	|id|        point|
	+--+-------------+
	| 0|[1,-1.0,-1.0]|
	| 1| [1,-1.0,1.0]|
	| 2| [1,1.0,-1.0]|
	+--+-------------+

### Polygon

	PolygonRecord = Row("id", "polygon")
	
	square = [
	  Point(1.0, 1.0),
	  Point(1.0, -1.0),
	  Point(-1.0, -1.0),
	  Point(-1.0, 1.0),
	  Point(1.0, 1.0)
	]

	rect = [
	  Point(0.0, 0.0),
	  Point(2.0, 0.0),
	  Point(2.0, 1.0),
	  Point(0.0, 1.0),
	  Point(0.0, 0.0)
	]

	polygons = sc.parallelize([
	  (0, Polygon([0], square)),
	  (1, Polygon([0], rect))])\
	.map(lambda x: PolygonRecord(*x)) \
	.toDF()
    	         
	polygons.show()                 
                 
	+--+--------------------+
	|id|             polygon|
	+--+--------------------+
	| 0|[5,ArrayBuffer(0)...|
	| 1|[5,ArrayBuffer(0)...|
	+--+--------------------+
                 
