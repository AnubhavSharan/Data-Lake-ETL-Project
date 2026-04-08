# Data Lake ETL Project

This project implements an ETL (Extract, Transform, Load) pipeline for a fitness tracking data lake using AWS Glue and Amazon S3. The pipeline processes data from accelerometer sensors, customer information, and step trainer devices to create trusted and curated datasets for machine learning analysis.

## Architecture

The data lake follows a multi-layer architecture:

- **Landing Zone**: Raw data ingestion from various sources
- **Trusted Zone**: Cleaned and validated data with business rules applied
- **Curated Zone**: Aggregated and transformed data ready for analytics and ML

## Data Sources

### Accelerometer Data
- **Landing Table**: `accelerometer_landing`
- **Schema**: timestamp (bigint), user (string), x/y/z (float)
- **Source**: S3://lakewithdata/accelerometer/landing/

### Customer Data
- **Landing Table**: `customer_landing`
- **Schema**: serialnumber, sharewithpublicasofdate, birthday, registrationdate, sharewithresearchasofdate, customername, email, lastupdatedate, phone, sharewithfriendsasofdate
- **Source**: Raw customer registration data

### Step Trainer Data
- **Landing Table**: `step_trainer_landing`
- **Schema**: sensorreadingtime (bigint), serialnumber (string), distancefromobject (int)
- **Source**: S3://lakewithdata/step-trainer/landing/

## ETL Jobs

### 1. Customer Trusted (`customer_trusted.py`)
- **Input**: customer_landing
- **Transformation**: Filter customers who have consented to research sharing (sharewithresearchasofdate IS NOT NULL)
- **Output**: customer_trusted (S3://lakewithdata/customer/trusted/)

### 2. Accelerometer Trusted (`accelerometer_trusted.py`)
- **Input**: customer_trusted, accelerometer_landing
- **Transformation**: Join accelerometer data with trusted customers on email
- **Output**: accelerometer_trusted (S3://lakewithdata/accelerometer/trusted/)

### 3. Step Trainer Trusted (`step_trainer_trusted.py`)
- **Input**: customer_trusted, step_trainer_landing
- **Transformation**: Join step trainer data with trusted customers on serial number
- **Output**: step_trainer_trusted (S3://lakewithdata/step_trainer/trusted/)

### 4. Machine Learning Curated (`machine_learning_curated.py`)
- **Input**: accelerometer_trusted, step_trainer_trusted
- **Transformation**: Join accelerometer and step trainer data on timestamp for ML features
- **Output**: machine_learning_curated (S3://lakewithdata/step_trainer/curated/)

## Data Quality

All ETL jobs include data quality checks using AWS Glue DataBrew:
- Column count validation (> 0)
- Data quality metrics publishing to CloudWatch

## Prerequisites

- AWS Account with appropriate permissions
- AWS Glue service access
- S3 bucket: `lakewithdata`
- Glue Database: `project_db`
- Python 3.x environment for local development

## Setup Instructions

1. **Create S3 Bucket Structure**:
   ```
   lakewithdata/
   ├── accelerometer/
   │   ├── landing/
   │   └── trusted/
   ├── customer/
   │   └── trusted/
   └── step-trainer/
       ├── landing/
       ├── trusted/
       └── curated/
   ```

2. **Run SQL Scripts**:
   Execute the SQL files in `sql_queries/` directory to create external tables in AWS Glue Catalog.

3. **Deploy Glue Jobs**:
   - Upload Python scripts from `python_code/` to AWS Glue
   - Configure job parameters and IAM roles
   - Schedule jobs or run manually

## Data Flow Diagrams

The `images/` directory contains visual representations of the data processing flows:

- `accelerometer_landing.png` - Accelerometer data landing zone
- `accelerometer_trusted.png` - Accelerometer trusted zone processing
- `customer_landing.png` - Customer data landing zone
- `customer_trusted.png` - Customer trusted zone processing
- `customer_curated.png` - Customer curated zone processing
- `step_trainer_landing.png` - Step trainer data landing zone
- `step_trainer_trusted.png` - Step trainer trusted zone processing
- `machine_learning_curated.png` - ML curated zone processing

## Technologies Used

- **AWS Glue**: ETL processing and data cataloging
- **Amazon S3**: Data lake storage
- **Apache Spark**: Data processing engine
- **AWS Glue DataBrew**: Data quality monitoring
- **JSON**: Data serialization format

## Monitoring

- Data quality metrics are published to CloudWatch
- Job execution logs available in AWS Glue console
- Table metadata managed through Glue Catalog

## Security Considerations

- Customer data filtering ensures only consented users' data is processed
- Data quality checks prevent corrupted data from entering trusted zones
- S3 bucket policies and IAM roles control access

## Future Enhancements

- Implement incremental processing for large datasets
- Add more sophisticated data validation rules
- Integrate with AWS Lake Formation for fine-grained access control
- Add automated testing for ETL pipelines</content>
<parameter name="filePath">c:\Users\anubh\Downloads\project_data\README.md