from pyspark.sql import SparkSession


class SparkSessionManager:
    """ Context manager for SparkSession """
    
    def __init__(self, app_name="vistra-gep-legacy-to-ems", shuffle_partitions=4):
        self.app_name = app_name
        self.shuffle_partitions = shuffle_partitions
        self.spark = None
        
    def conn(self):
        """ create spark session """
        if not self.spark:
            self.spark = (SparkSession.builder.appName(self.app_name)
                          .config("spark.sql.shuffle.partitions", str(self.shuffle_partitions))  #eg: partitioning for performance tuning into 4 clusters
                          .config("spark.sql.session.timeZone", "UTC")
                          .getOrCreate())
        return self.spark

    
    def read_source(self, path):
        """ spark read source csv """
        if self.spark is None:
            self.conn()
        return (
            self.spark.read
            .option("header", True).option("inferSchema", False)
            .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
            .csv(path)
        )
        
        
        
    def stop(self):
        """stop spark session."""

        if self.spark is not None:
            self.spark.stop()
            self.spark = None