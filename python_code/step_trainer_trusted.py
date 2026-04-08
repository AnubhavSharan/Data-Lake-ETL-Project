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

# Script generated for node customer_curated
customer_curated_node1758778666238 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="customer_curated", transformation_ctx="customer_curated_node1758778666238")

# Script generated for node step_trainer_landing
step_trainer_landing_node1758778667232 = glueContext.create_dynamic_frame.from_catalog(database="project_db", table_name="step_trainer_landing", transformation_ctx="step_trainer_landing_node1758778667232")

# Script generated for node SQL Query
SqlQuery0 = '''
select s_t_landing.* from c_curated inner join s_t_landing on c_curated.serialnumber=s_t_landing.serialnumber
'''
SQLQuery_node1758778736129 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"c_curated":customer_curated_node1758778666238, "s_t_landing":step_trainer_landing_node1758778667232}, transformation_ctx = "SQLQuery_node1758778736129")

# Script generated for node step_trainer_trusted
EvaluateDataQuality().process_rows(frame=SQLQuery_node1758778736129, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1758775590971", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
step_trainer_trusted_node1758778862348 = glueContext.getSink(path="s3://lakewithdata/step_trainer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="step_trainer_trusted_node1758778862348")
step_trainer_trusted_node1758778862348.setCatalogInfo(catalogDatabase="project_db",catalogTableName="step_trainer_trusted")
step_trainer_trusted_node1758778862348.setFormat("json")
step_trainer_trusted_node1758778862348.writeFrame(SQLQuery_node1758778736129)
job.commit()