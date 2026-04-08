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

# Script generated for node accelerometer_trusted
accelerometer_trusted_node1758779237451 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="accelerometer_trusted", transformation_ctx="accelerometer_trusted_node1758779237451")

# Script generated for node step_trainer_trusted
step_trainer_trusted_node1758779238172 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="step_trainer_trusted", transformation_ctx="step_trainer_trusted_node1758779238172")

# Script generated for node SQL Query
SqlQuery0 = '''
select a_trusted.user,s_t_trusted.*,a_trusted.x,a_trusted.y,a_trusted.z from 
a_trusted inner join s_t_trusted on a_trusted.timestamp=s_t_trusted.sensorreadingtime;
'''
SQLQuery_node1758779339502 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"a_trusted":accelerometer_trusted_node1758779237451, "s_t_trusted":step_trainer_trusted_node1758779238172}, transformation_ctx = "SQLQuery_node1758779339502")

# Script generated for node machine_learning_curated
EvaluateDataQuality().process_rows(frame=SQLQuery_node1758779339502, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1758775590971", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
machine_learning_curated_node1758779767595 = glueContext.getSink(path="s3://lakewithdata/step_trainer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="machine_learning_curated_node1758779767595")
machine_learning_curated_node1758779767595.setCatalogInfo(catalogDatabase="project_db",catalogTableName="machine_learning_curated")
machine_learning_curated_node1758779767595.setFormat("json")
machine_learning_curated_node1758779767595.writeFrame(SQLQuery_node1758779339502)
job.commit()