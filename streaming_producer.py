from confluent_kafka import Producer
import json
import time
from configs import *

# Kafka producer configuration
conf = {
    'bootstrap.servers': BOOTSTRAP_SERVER,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': '$ConnectionString',
    'sasl.password': CONNECTION_STRING,
}

REVIEWS_JSON_FILE = "data/processed/Magazine_Subscriptions.jsonl"
METADATA_JSON_FILE = "data/processed/meta_Magazine_Subscriptions.jsonl"
REVIEW_MAPPING_KEYS = {
    "rating": "rating",
    "title": "review_title",
    "text": "review_text",
    "asin": "product_id",
    "parent_asin": "parent_product_id",
    "user_id": "user_id",
    "timestamp": "timestamp",
    "helpful_vote": "helpful_vote",
    "verified_purchase": "verified_purchase",
    "images": "review_images"
}
METADATA_MAPPING_KEYS = {
    "main_category": "category",
    "title": "product_title",
    "price": "price",
    "store": "store",
    "Brand": "brand",
    "Material": "material",
    "Style": "style",
    "Color": "color",
    "Manufacturer": "manufacturer",
    "features": "features",
    "description": "description",
    "Date First Available": "first_available",
    "Package Dimensions": "package_dimensions",
    "images": "product_images"
}

reviews_list = []
metadata_list = []
with open(REVIEWS_JSON_FILE) as items:
    for item in items:
        reviews_list.append(json.loads(item))
with open(METADATA_JSON_FILE) as items:
    for item in items:
        metadata_list.append(json.loads(item))

# Produce streaming data
producer = Producer(conf)

print("[INFO] Connect to Event Hub successfully !!!")

for r in reviews_list:
    merge_data = {}
    for m in metadata_list:
        if r["parent_asin"] == m["parent_asin"]:
            # Process reviews
            for k in REVIEW_MAPPING_KEYS.keys():
                if k == "images":
                    links = []
                    for image in r[k]:
                        links.append(r[k]["medium_image_url"])
                    merge_data[REVIEW_MAPPING_KEYS[k]] = links
                else:
                    merge_data[REVIEW_MAPPING_KEYS[k]] = r.get(k, None)

            # Process metadata
            for k in METADATA_MAPPING_KEYS.keys():
                if k == "images":
                    links = []
                    for image in m[k]:
                        links.append(image["large"])
                    merge_data[METADATA_MAPPING_KEYS[k]] = links
                elif k in ["Brand", "Material", "Style", "Color", "Manufacturer", "Date First Available", "Package Dimensions"]:
                    merge_data[METADATA_MAPPING_KEYS[k]] = m["details"].get(k, None)
                else:
                    merge_data[METADATA_MAPPING_KEYS[k]] = m.get(k, None)

    print(merge_data)
    print()
    producer.produce(KAFKA_TOPIC, value=json.dumps(merge_data).encode('utf-8'))
    time.sleep(5)