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

# Script generated for node Amazon S3
AmazonS3_node1761101361311 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://hangmanprojectengineer/customer/landing/"], "recurse": True}, transformation_ctx="AmazonS3_node1761101361311")

# Script generated for node SQL Query Filter
SqlQuery1425 = '''
select * from myDataSource
WHERE myDataSource.sharewithresearchasofdate != 0;
'''
SQLQueryFilter_node1761110196625 = sparkSqlQuery(glueContext, query = SqlQuery1425, mapping = {"myDataSource":AmazonS3_node1761101361311}, transformation_ctx = "SQLQueryFilter_node1761110196625")

# Script generated for node Trusted Customer Zone
EvaluateDataQuality().process_rows(frame=SQLQueryFilter_node1761110196625, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1761101310434", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
TrustedCustomerZone_node1761102057199 = glueContext.getSink(path="s3://hangmanprojectengineer/customer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="TrustedCustomerZone_node1761102057199")
TrustedCustomerZone_node1761102057199.setCatalogInfo(catalogDatabase="hangman-stedi-project",catalogTableName="customer_trusted")
TrustedCustomerZone_node1761102057199.setFormat("json")
TrustedCustomerZone_node1761102057199.writeFrame(SQLQueryFilter_node1761110196625)
job.commit()