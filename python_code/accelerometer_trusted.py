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

# Script generated for node customer_trusted
customer_trusted_node1758777235678 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="customer_trusted", transformation_ctx="customer_trusted_node1758777235678")

# Script generated for node accelerometer_landing
accelerometer_landing_node1758777236778 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="accelerometer_landing", transformation_ctx="accelerometer_landing_node1758777236778")

# Script generated for node SQL Query
SqlQuery0 = '''
select a_landing.* from c_trusted inner join a_landing on c_trusted.email=a_landing.user  

'''
SQLQuery_node1758777293174 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"c_trusted":customer_trusted_node1758777235678, "a_landing":accelerometer_landing_node1758777236778}, transformation_ctx = "SQLQuery_node1758777293174")

# Script generated for node accelerometer_trusted
EvaluateDataQuality().process_rows(frame=SQLQuery_node1758777293174, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1758775590971", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
accelerometer_trusted_node1758777530218 = glueContext.getSink(path="s3://lakewithdata/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="accelerometer_trusted_node1758777530218")
accelerometer_trusted_node1758777530218.setCatalogInfo(catalogDatabase="project_db",catalogTableName="accelerometer_trusted")
accelerometer_trusted_node1758777530218.setFormat("json")
accelerometer_trusted_node1758777530218.writeFrame(SQLQuery_node1758777293174)
job.commit()