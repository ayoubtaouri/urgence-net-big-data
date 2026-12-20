"""Initialisation idempotente ; ne remplace pas les objets déjà présents."""
import json
import boto3
from botocore.exceptions import ClientError
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

s3 = boto3.client('s3', endpoint_url='http://minio:9000',
                  aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin123')
try:
    s3.head_bucket(Bucket='lake')
except ClientError as error:
    if error.response['Error']['Code'] not in ('404', 'NoSuchBucket'):
        raise
    s3.create_bucket(Bucket='lake')
key = 'bronze/history/urgences_history.jsonl'
try:
    s3.head_object(Bucket='lake', Key=key)
except ClientError as error:
    if error.response['Error']['Code'] not in ('404', 'NoSuchKey'):
        raise
    s3.upload_file('/workspace/data/urgences_history.jsonl', 'lake', key)
admin = KafkaAdminClient(bootstrap_servers='kafka:29092', client_id='urgence-init')
for topic in ['urgences', 'urgences-watermark-demo']:
    try:
        admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
print(json.dumps(admin.describe_topics(['urgences', 'urgences-watermark-demo']), default=str, indent=2))
admin.close()
print('Initialisation OK : lake, historique Bronze, topics à trois partitions.')
