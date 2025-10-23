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

# Script generated for node Amazon S3 Step Trainer
AmazonS3StepTrainer_node1761223909786 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://hangmanprojectengineer/step_trainer/landing/"], "recurse": True}, transformation_ctx="AmazonS3StepTrainer_node1761223909786")

# Script generated for node Amazon S3 Trusted Customer
AmazonS3TrustedCustomer_node1761224012858 = glueContext.create_dynamic_frame.from_catalog(database="hangman-stedi-project", table_name="customer_curated", transformation_ctx="AmazonS3TrustedCustomer_node1761224012858")

# Script generated for node Renamed keys for Join Customer v Step Trainer
RenamedkeysforJoinCustomervStepTrainer_node1761229155497 = ApplyMapping.apply(frame=AmazonS3StepTrainer_node1761223909786, mappings=[("sensorreadingtime", "bigint", "right_sensorreadingtime", "bigint"), ("serialnumber", "string", "right_serialnumber", "string"), ("distancefromobject", "int", "right_distancefromobject", "bigint")], transformation_ctx="RenamedkeysforJoinCustomervStepTrainer_node1761229155497")

# Script generated for node SQL Query
SqlQuery1707 = '''
SELECT step.right_sensorreadingtime, step.right_serialnumber, step.right_distancefromobject
FROM step
INNER JOIN customer ON customer.serialnumber = step.right_serialnumber;

'''
SQLQuery_node1761224137973 = sparkSqlQuery(glueContext, query = SqlQuery1707, mapping = {"customer":AmazonS3TrustedCustomer_node1761224012858, "step":RenamedkeysforJoinCustomervStepTrainer_node1761229155497}, transformation_ctx = "SQLQuery_node1761224137973")

# Script generated for node Amazon S3 Step Trainer Trusted
EvaluateDataQuality().process_rows(frame=SQLQuery_node1761224137973, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1761223892252", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3StepTrainerTrusted_node1761225207289 = glueContext.getSink(path="s3://hangmanprojectengineer/step_trainer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3StepTrainerTrusted_node1761225207289")
AmazonS3StepTrainerTrusted_node1761225207289.setCatalogInfo(catalogDatabase="hangman-stedi-project",catalogTableName="step_trained_trusted")
AmazonS3StepTrainerTrusted_node1761225207289.setFormat("json")
AmazonS3StepTrainerTrusted_node1761225207289.writeFrame(SQLQuery_node1761224137973)
job.commit()