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
customer_trusted_node1758778044568 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="customer_trusted", transformation_ctx="customer_trusted_node1758778044568")

# Script generated for node accelerometer_trusted
accelerometer_trusted_node1758778044954 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="accelerometer_trusted", transformation_ctx="accelerometer_trusted_node1758778044954")

# Script generated for node SQL Query
SqlQuery0 = '''
select distinct c_trusted.* from c_trusted inner join a_trusted on c_trusted.email=a_trusted.user
'''
SQLQuery_node1758778094720 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"c_trusted":customer_trusted_node1758778044568, "a_trusted":accelerometer_trusted_node1758778044954}, transformation_ctx = "SQLQuery_node1758778094720")

# Script generated for node customer_curated
EvaluateDataQuality().process_rows(frame=SQLQuery_node1758778094720, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1758775590971", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
customer_curated_node1758778256085 = glueContext.getSink(path="s3://lakewithdata/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="customer_curated_node1758778256085")
customer_curated_node1758778256085.setCatalogInfo(catalogDatabase="project_db",catalogTableName="customer_curated")
customer_curated_node1758778256085.setFormat("json")
customer_curated_node1758778256085.writeFrame(SQLQuery_node1758778094720)
job.commit()