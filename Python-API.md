# Python API

Magellan is hosted on [Spark Packages](http://spark-packages.org/package/harsha2010/magellan)

When launching the Spark Shell, Magellan can be included like any other spark package using the --packages option:

	> $SPARK_HOME/bin/pyspark --packages harsha2010:magellan:1.0.0-s_2.10

A few common packages you might want to import within Magellan
	
	from magellan.types import Point
	from pyspark.sql import Row, SQLContext

## Data Structures

### Point

	Record = Row("id", "point")
	df = sc.parallelize([(0, Point(1.0, 1.0)),
                     	  (1, Point(1.0, 2.0)),
                     	  (2, Point(-1.5, 1.5)),
                     	  (3, Point(3.5, 0.0))]) \
			.map(lambda x: Record(*x)).toDF()

	df.show()
	
	+--+------------+
	|id|       point|
	+--+------------+
	| 0| [1,1.0,1.0]|
	| 1| [1,1.0,2.0]|
	| 2|[1,-1.5,1.5]|
	| 3| [1,3.5,0.0]|
	+--+------------+

### Polygon

	from magellan.types import Polygon
	PolygonRecord = Row("id", "polygon")
	
	polygondf = sc.parallelize([(0, Polygon([0],    [Point(2.5, 2.5), Point(2.5, 2.75), Point(2.75, 2.75), Point(2.5, 2.5)])),
    							 (1, Polygon([0], [Point(0.5, 0.5), Point(0.5, 0.75), Point(0.75, 0.75), Point(0.5, 0.5)])),
                				 (2, Polygon([0], [Point(0.0, 0.0), Point(0.0, 1.0), Point(1.0, 1.0), Point(1.0, 0.0), Point(0.0, 0.0)]))]) \
                 .map(lambda x: PolygonRecord(*x)).toDF()
                 
	polygondf.show()                 
                 
	+--+--------------------+
	|id|             polygon|
	+--+--------------------+
	| 0|[5,ArrayBuffer(0)...|
	| 1|[5,ArrayBuffer(0)...|
	| 2|[5,ArrayBuffer(0)...|
	+--+--------------------+
                 

