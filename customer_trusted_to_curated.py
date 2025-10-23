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
AmazonS3Accelerometer_node1761230137854 = glueContext.create_dynamic_frame.from_catalog(database="hangman-stedi-project", table_name="accelerometer_trusted", transformation_ctx="AmazonS3Accelerometer_node1761230137854")

# Script generated for node AWS Glue Data Catalog Customer
AWSGlueDataCatalogCustomer_node1761230135170 = glueContext.create_dynamic_frame.from_catalog(database="hangman-stedi-project", table_name="customer_trusted", transformation_ctx="AWSGlueDataCatalogCustomer_node1761230135170")

# Script generated for node SQL Query
SqlQuery1599 = '''
select distinct serialnumber, sharewithpublicasofdate, 
birthday, registrationdate, sharewithresearchasofdate, 
customername, email, lastupdatedate, phone, sharewithfriendsasofdate
from customer inner join accel on (customer.email = accel.user)
'''
SQLQuery_node1761230305029 = sparkSqlQuery(glueContext, query = SqlQuery1599, mapping = {"customer":AWSGlueDataCatalogCustomer_node1761230135170, "accel":AmazonS3Accelerometer_node1761230137854}, transformation_ctx = "SQLQuery_node1761230305029")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1761230305029, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1761230085877", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1761230458007 = glueContext.getSink(path="s3://hangmanprojectengineer/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1761230458007")
AmazonS3_node1761230458007.setCatalogInfo(catalogDatabase="hangman-stedi-project",catalogTableName="customer_curated")
AmazonS3_node1761230458007.setFormat("json")
AmazonS3_node1761230458007.writeFrame(SQLQuery_node1761230305029)
job.commit()