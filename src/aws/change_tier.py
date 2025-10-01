# This script changes the storage class of the latest versions of objects in specified S3 buckets to STANDARD.
# It uses multithreading to speed up the process.
# This help me to reduce costs on S3 by moving small objects from more expensive storage classes to STANDARD.

import boto3
from dotenv import load_dotenv
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
load_dotenv()

BUCKET_NAMES = os.getenv("AWS_BUCKET_NAMES").split(",")
REGION = os.getenv("AWS_REGION")
STORAGE_CLASS = "STANDARD"

s3 = boto3.client("s3", 
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY"),
                aws_secret_access_key=os.getenv("AWS_SECRET_KEY"),
                region_name=REGION)

paginator = s3.get_paginator("list_object_versions")

to_update = []
total_pages = 0

for BUCKET_NAME in BUCKET_NAMES:
    print(f"Processing bucket: {BUCKET_NAME}")
    
    for page in paginator.paginate(Bucket=BUCKET_NAME):
        versions = page.get("Versions", [])
        total_pages += 1
        print(f"Page {total_pages}, object counts: {len(to_update)}")

        for v in versions:
            if v["IsLatest"]:
                if v.get("StorageClass", STORAGE_CLASS) != STORAGE_CLASS:
                    to_update.append({
                        "Bucket": BUCKET_NAME,
                        "Key": v["Key"],
                        "VersionId": v["VersionId"]
                    })

print(f"objects to change to STANDARD: {len(to_update)}")

total_to_update = len(to_update)
updated_count = 0

def update_object(obj):
    try:
        s3.copy_object(
            Bucket=obj["Bucket"],
            CopySource={"Bucket": obj["Bucket"], "Key": obj["Key"], "VersionId": obj["VersionId"]},
            Key=obj["Key"],
            StorageClass=STORAGE_CLASS,
            MetadataDirective="COPY" 
        )
        return (obj, None)
    except Exception as e:
        return (obj, e)

with ThreadPoolExecutor(max_workers=10) as executor:
    futures = [executor.submit(update_object, obj) for obj in to_update]
    for future in as_completed(futures):
        obj, error = future.result()
        updated_count += 1
        remaining = total_to_update - updated_count
        if not error:
            print(f"Updated to {STORAGE_CLASS}: {obj['Key']} (version: {obj['VersionId']}). Total updated: {updated_count}. remeinig: {remaining}")
        else:
            print(f"Erro ao atualizar {obj['Key']}: {error}")