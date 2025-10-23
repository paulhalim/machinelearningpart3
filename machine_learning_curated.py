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

# Script generated for node Step Trusted
StepTrusted_node1761231954778 = glueContext.create_dynamic_frame.from_catalog(database="hangman-stedi-project", table_name="step_trainer_trusted", transformation_ctx="StepTrusted_node1761231954778")

# Script generated for node Accel
Accel_node1761231955426 = glueContext.create_dynamic_frame.from_catalog(database="hangman-stedi-project", table_name="accelerometer_trusted", transformation_ctx="Accel_node1761231955426")

# Script generated for node SQL Query
SqlQuery1726 = '''
select * from accel
join step on (step.right_sensorreadingtime = accel.timestamp);
'''
SQLQuery_node1761227305016 = sparkSqlQuery(glueContext, query = SqlQuery1726, mapping = {"step":StepTrusted_node1761231954778, "accel":Accel_node1761231955426}, transformation_ctx = "SQLQuery_node1761227305016")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1761227305016, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1761223892252", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1761227409267 = glueContext.getSink(path="s3://hangmanprojectengineer/customer/machine_learning_curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1761227409267")
AmazonS3_node1761227409267.setCatalogInfo(catalogDatabase="hangman-stedi-project",catalogTableName="machine_learning_curated")
AmazonS3_node1761227409267.setFormat("json")
AmazonS3_node1761227409267.writeFrame(SQLQuery_node1761227305016)
job.commit()