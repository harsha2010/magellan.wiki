# Example 1: Uber

Uber has made a dataset available [here](https://www.google.com/url?q=https%3A%2F%2Fraw.githubusercontent.com%2Fdima42%2Fuber-gps-analysis%2Fmaster%2Fgpsdata%2Fall.tsv&sa=D&sntz=1&usg=AFQjCNGFbsMyKJYGVsV_oaqRLU5HDzqZSg). This dataset represents the GPS coordinates of a variety of trips within San Francisco, consisting of the following columns: `tripId`, `timestamp`, `latitude` and `longitude`.

Our goal in this example is to join the Uber dataset with the San Francisco neighborhoods dataset [here](http://www.arcgis.com/home/item.html?id=3b2a461c2c7848899b7b4cbfa9ebdb67) to obtain some interesting insights into the patterns of Uber trips in SF.

Some imports first:

    import magellan.{Point, Polygon, PolyLine}
    import magellan.coord.NAD83
    import org.apache.spark.sql.magellan.MagellanContext
    import org.apache.spark.sql.magellan.dsl.expressions._
    import org.apache.spark.sql.Row
    import org.apache.spark.sql.types._

Initialize a new SQL Context 

    val magellanContext = new MagellanContext(sc)

Read the Uber dataset into a `DataFrame`:

	case class UberRecord(tripId: String, timestamp: String, point: Point)

	val uber = sc.textFile("/uber.tsv").
	  map { line =>
	    val parts = line.split("\t")
	    val tripId = parts(0)
	    val timestamp = parts(1)
	    val point = Point(parts(3).toDouble, parts(2).toDouble)
	    UberRecord(tripId, timestamp, point)
	  }.
	  repartition(100).
	  toDF().
	  cache()
	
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
	

Read the SF neighborhoods shapefiles into a `DataFrame`:

	val neighborhoods = magellanContext.read.format("magellan").
	  load("/neighborhoods").
	  select($"polygon", $"metadata").
	  cache()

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

Next, join the Uber dataset with the neighborhoods dataset to add neighborhood as a feature to the former. Before we do this, however, we need to ensure that the two datasets use the same coordinate system. In this example, we will translate the Uber dataset to use the coordinate system used by the neighborhoods dataset: State Plane Coordinate System (ID=403).

We can transform shapes in Magellan using a transformer as follows:

	val transformer: Point => Point = (point: Point) => {
	  val from = new NAD83(Map("zone" -> 403)).from()
	  val p = point.transform(from)
	  new Point(3.28084 * p.x, 3.28084 * p.y)
	}

	val uberTransformed = uber.
	  withColumn("lambert", $"point".transform(transformer)).
	  cache()
	
	val joined = neighborhoods.
	  join(uberTransformed).
	  where($"lambert".within($"polygon")).
	  select($"tripId", $"timestamp", explode($"metadata").as(Seq("k", "v"))).
	  withColumnRenamed("v", "neighborhood").
	  drop("k").
	  cache()

	joined.show(10)

	+------+--------------------+--------------------+
	|tripId|           timestamp|        neighborhood|
	+------+--------------------+--------------------+
	| 00002|2007-01-06T06:23:...|Marina           ...|
	| 00006|2007-01-04T01:04:...|Marina           ...|
	| 00008|2007-01-03T00:59:...|Castro/Upper Mark...|
	| 00011|2007-01-06T09:08:...|Russian Hill     ...|
	| 00014|2007-01-02T05:18:...|Mission          ...|
	| 00016|2007-01-04T14:08:...|South of Market  ...|
	| 00017|2007-01-07T05:56:...|Bernal Heights   ...|
	| 00018|2007-01-02T06:02:...|Financial Distric...|
	| 00023|2007-01-05T06:12:...|Western Addition ...|
	| 00026|2007-01-07T07:06:...|Downtown/Civic Ce...|
	+------+--------------------+--------------------+

We can also look up a point by its latitude and longitude, convert it to Lambert coordinates using the transformer above, and see what neighborhood this point belongs to as follows:

	neighborhoods.filter(point(6002280.813350363, 2119807.1564569413).within($"polygon")).
	  select($"metadata"("neighborho")).
	  show()

Now that we have the neighborhood as a context, lets look at the neighborhoods with least uber trips

    import org.apache.spark.sql.functions._
    joined.groupBy($"neighborhood").agg(countDistinct("tripId").as("trips")).orderBy("trips").show()
