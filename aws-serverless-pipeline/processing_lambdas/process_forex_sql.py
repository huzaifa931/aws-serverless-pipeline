import json
import boto3
import pymssql

s3 = boto3.client('s3')
BUCKET_NAME = "data-hackathon-smit-huzaifa"

# DB Config (In production, use AWS Secrets Manager)
DB_HOST = "database-1.c//////8.us-east-1.rds.amazonaws.com"
DB_USER = "admin"
DB_PASS = "Hackathon2025User"
DB_NAME = "ExchangeRatesDB"

def lambda_handler(event, context):
    conn = None
    try:
        conn = pymssql.connect(
            server=DB_HOST, user=DB_USER, password=DB_PASS, database=DB_NAME,
            port=1433, autocommit=True
        )
        cursor = conn.cursor()

        for record in event['Records']:
            # Decode SNS -> SQS -> S3 Event
            sns_body = json.loads(record['body'])
            s3_event = json.loads(sns_body['Message'])
            s3_key = s3_event['Records'][0]['s3']['object']['key']

            response = s3.get_object(Bucket=BUCKET_NAME, Key=s3_key)
            content = json.loads(response['Body'].read().decode('utf-8'))
            
            rates = content['data']
            meta = content['metadata']
            
            # Target Currencies
            targets = ['EUR', 'GBP', 'JPY', 'PKR', 'INR', 'CAD']
            
            for curr, rate in rates.items():
                if curr in targets:
                    sql = "INSERT INTO ExchangeRates (BASE_CURRENCY, TARGET_CURRENCY, RATE, INGEST_TIMESTAMP) VALUES (%s, %s, %s, %s)"
                    cursor.execute(sql, ('USD', curr, str(rate), meta['timestamp_ingest']))
            
            print(f"Processed {s3_key}")

    except Exception as e:
        print(f"Error: {e}")
        raise e
    finally:
        if conn: conn.close()