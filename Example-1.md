# Example 1: Uber

Uber has made a dataset available [here](https://www.google.com/url?q=https%3A%2F%2Fraw.githubusercontent.com%2Fdima42%2Fuber-gps-analysis%2Fmaster%2Fgpsdata%2Fall.tsv&sa=D&sntz=1&usg=AFQjCNGFbsMyKJYGVsV_oaqRLU5HDzqZSg)

The dataset consists of a tripId, the timestamp, the latitude and longitude and represents the GPS coordinates of a variety of trips within San Francisco.

Our goal in this example will be to join the Uber dataset with the San Francisco neighborhood dataset [here](http://www.arcgis.com/home/item.html?id=3b2a461c2c7848899b7b4cbfa9ebdb67) to obtain some interesting insights into the patterns of Uber trips in SF.

Some Imports first:

	import org.apache.spark.sql.magellan.dsl.expressions._
	import magellan.{Point, PolyLine, Polygon}
	import org.apache.spark.sql.Row
	import org.apache.spark.sql.types._
	import magellan.coord.NAD83

Read the Uber Data Set into a Data Frame:

	case class UberRecord(tripId: String, timestamp: String, point: Point)

	val uber = sc.textFile("/tmp/uber").map(line => {
	val s = line.split("\t"); 
		UberRecord(s(0), s(1), Point(s(3).toDouble, s(2).toDouble))
	}).repartition(100).toDF().cache()
	
	uber.show(5)
	
	+------+--------------------+--------------------+
	|tripId|           timestamp|               point|
	+------+--------------------+--------------------+
	| 00002|2007-01-06T06:23:...|Point(-122.436298...|
	| 00006|2007-01-04T01:04:...|Point(-122.429251...|
	| 00008|2007-01-03T00:59:...|Point(-122.444698...|
	| 00011|2007-01-06T09:08:...|Point(-122.422785...|
	| 00014|2007-01-02T05:18:...|Point(-122.422255...|
	+------+--------------------+--------------------+
	

Read the SF Neighborhoods Shape Files into a Data Frame:

	val neighborhoods = sqlContext.read.
		format("magellan").
		load("/Users/rsriharsha/data/sf_neighborhoods/").
		select($"polygon", $"metadata").cache()


		neighborhoods.select(explode($"metadata").as(Seq("k", "v"))).show()
		
		+----------+--------------------+
		|         k|                   v|
		+----------+--------------------+
		|neighborho|Twin Peaks       ...|
		|neighborho|Pacific Heights  ...|
		|neighborho|Visitacion Valley...|
		|neighborho|Potrero Hill     ...|
		|neighborho|Crocker Amazon   ...|
		|neighborho|Outer Mission    ...|
		|neighborho|Bayview          ...|
		|neighborho|Lakeshore        ...|
		|neighborho|Russian Hill     ...|
		|neighborho|Golden Gate Park ...|
		|neighborho|Outer Sunset     ...|
		|neighborho|Inner Sunset     ...|
		|neighborho|Excelsior        ...|
		|neighborho|Outer Richmond   ...|
		|neighborho|Parkside         ...|
		|neighborho|Bernal Heights   ...|
		|neighborho|Noe Valley       ...|
		|neighborho|Presidio         ...|
		|neighborho|Nob Hill         ...|
		|neighborho|Financial Distric...|
		+----------+--------------------+
	
Join the Uber Data Set with Neighborhood Data to add neighborhood as a feature to the Uber Data Set.

Before we do this, we need to transform the uber data set as well as the SF Neighborhoods data set into the same coordinate system.

Notice that the SF Neighborhood dataset is in State Plane Coordinate System (ID=403).

We can transform shapes in Magellan using a Transformer as follows:

	val transformer: Point => Point = (point: Point) => {
  		val from = new NAD83(Map("zone" -> 403)).from()
  		val p = point.transform(from)
  		new Point(3.28084 * p.x, 3.28084 * p.y)
	}
	val uber_transformed = uber.withColumn("lambert", $"point" 		transform(transformer) ).cache()
	
	val joined = uber_transformed.join(neighborhoods).where($"lambert" within $"polygon").cache()

We can also look up a point by its latitude/longitude, convert it to Lambert Coordinates using the transformer above, and see what neighborhood this point belongs in.

	neighborhoods.filter(point(6002280.813350363, 2119807.1564569413) within $"polygon").select($"metadata"("neighborho")).show()

