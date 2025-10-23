import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Amazon S3 Accelerometer
AmazonS3Accelerometer_node1761108779950 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://hangmanprojectengineer/accelerometer/landing/"], "recurse": True}, transformation_ctx="AmazonS3Accelerometer_node1761108779950")

# Script generated for node Amazon S3 Customer Trusted
AmazonS3CustomerTrusted_node1761108784313 = glueContext.create_dynamic_frame.from_catalog(database="hangman-stedi-project", table_name="customer_trusted", transformation_ctx="AmazonS3CustomerTrusted_node1761108784313")

# Script generated for node Customer Privacy Filter
CustomerPrivacyFilter_node1761109158514 = Join.apply(frame1=AmazonS3Accelerometer_node1761108779950, frame2=AmazonS3CustomerTrusted_node1761108784313, keys1=["user"], keys2=["email"], transformation_ctx="CustomerPrivacyFilter_node1761109158514")

# Script generated for node SQL Query
SqlQuery1403 = '''
select user, timestamp, x, y, z from myDataSource

'''
SQLQuery_node1761112326777 = sparkSqlQuery(glueContext, query = SqlQuery1403, mapping = {"myDataSource":CustomerPrivacyFilter_node1761109158514}, transformation_ctx = "SQLQuery_node1761112326777")

# Script generated for node Amazon S3 Accelerometer Trusted
EvaluateDataQuality().process_rows(frame=SQLQuery_node1761112326777, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1761107708712", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3AccelerometerTrusted_node1761108790252 = glueContext.getSink(path="s3://hangmanprojectengineer/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3AccelerometerTrusted_node1761108790252")
AmazonS3AccelerometerTrusted_node1761108790252.setCatalogInfo(catalogDatabase="hangman-stedi-project",catalogTableName="accelerometer_trusted")
AmazonS3AccelerometerTrusted_node1761108790252.setFormat("json")
AmazonS3AccelerometerTrusted_node1761108790252.writeFrame(SQLQuery_node1761112326777)
job.commit()